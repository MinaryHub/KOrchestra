package main

import (
	"context"
	"encoding/hex"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"syscall"
	"time"

	"github.com/MinaryHub/KOrchestra/internal/api"
	"github.com/MinaryHub/KOrchestra/internal/auth"
	"github.com/MinaryHub/KOrchestra/internal/store"
	"github.com/MinaryHub/KOrchestra/internal/syncbus"
	"github.com/MinaryHub/KOrchestra/internal/syncrules"
	"github.com/knoxxr/bangdb/replication"
)

var version = "dev"

func main() {
	showVer := flag.Bool("version", false, "Print korchestra version and exit")
	dbPath := flag.String("db", "korchestra.db", "BangDB file path (or :memory:)")
	dbKeyEnv := flag.String("db-key-env", "", "Optional env var holding 64-char hex (32-byte) AES-256-XTS encryption key")
	backupDir := flag.String("backup-dir", "", "Optional directory for periodic online BangDB backups")
	backupEvery := flag.Duration("backup-interval", 24*time.Hour, "Interval for periodic online BangDB backups")
	replicaListen := flag.String("replica-listen", "", "Optional TCP address to serve BangDB WAL replication (e.g. :7070)")
	replicaToken := flag.String("replica-token", "", "Shared secret token for BangDB replication")
	addr := flag.String("addr", "127.0.0.1:8070", "HTTP listen address")
	tlsCert := flag.String("tls-cert", "", "Optional TLS certificate PEM file (enables HTTPS)")
	tlsKey := flag.String("tls-key", "", "Optional TLS private key PEM file (enables HTTPS)")
	bangdbToken := flag.String("bangdb-token", "", "Optional Bearer token for /bangdb/ HTTP API")
	authTokens := flag.String("auth-tokens", "", "Department Bearer tokens: PM=sec1,DESIGN=sec2,ELEC=sec3,...")
	authFile := flag.String("auth-file", "", "Optional JSON file mapping DEPT -> Bearer token")
	authAuto := flag.Bool("auth-auto", false, "Generate and print random department Bearer tokens on startup")
	demo := flag.Bool("demo", false, "Seed a sample multi-department automation cell project if none exists")
	autoSync := flag.Bool("autosync", true, "Enable live Auto-Sync Rules (DESIGN -> PanelCraft AI / KStruct / KYNEX -> Control)")
	pcProject := flag.String("panelcraft-project", "", "Optional target PanelCraft AI project ID (auto-discovers if empty)")
	flag.Parse()

	if *showVer {
		fmt.Printf("korchestra %s\n", version)
		return
	}

	ctx, cancelRun := context.WithCancel(context.Background())
	defer cancelRun()

	var openOpts store.OpenOptions
	if *dbKeyEnv != "" {
		rawHex := os.Getenv(*dbKeyEnv)
		key, err := hex.DecodeString(rawHex)
		if err != nil || len(key) != 32 {
			log.Fatalf("env %s must contain 64 hex chars (32-byte AES-256-XTS key)", *dbKeyEnv)
		}
		openOpts.EncryptionKey = key
	}

	st, err := store.OpenWithOptions(ctx, *dbPath, openOpts)
	if err != nil {
		log.Fatalf("store open: %v", err)
	}
	defer st.Close()

	if *replicaListen != "" {
		primary := replication.NewPrimary(st.DB(), replication.PrimaryOptions{Token: *replicaToken})
		go func() {
			log.Printf("BangDB Replication Primary listening on %s", *replicaListen)
			if err := primary.ListenAndServe(*replicaListen); err != nil {
				log.Printf("replication primary stopped: %v", err)
			}
		}()
	}

	if *backupDir != "" && *backupEvery > 0 {
		if err := os.MkdirAll(*backupDir, 0o750); err != nil {
			log.Fatalf("create backup-dir: %v", err)
		}
		go func() {
			t := time.NewTicker(*backupEvery)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case now := <-t.C:
					dest := filepath.Join(*backupDir, fmt.Sprintf("korchestra-%s.db", now.Format("20060102-150405")))
					if err := st.Backup(ctx, dest); err != nil {
						log.Printf("online backup error: %v", err)
					} else {
						log.Printf("online backup saved: %s", dest)
					}
				}
			}
		}()
	}

	if err := st.SeedDefaultOrg(ctx); err != nil {
		log.Fatalf("seed org: %v", err)
	}

	bus := syncbus.New()
	if *demo {
		if err := seedDemoProject(ctx, st, bus); err != nil {
			log.Fatalf("seed demo: %v", err)
		}
	}

	tokens := make(map[string]string)
	if *authAuto {
		tokens = auth.GenerateDefaultTokens()
	}
	if *authFile != "" {
		loaded, err := auth.LoadTokenFile(*authFile)
		if err != nil {
			log.Fatalf("load auth file: %v", err)
		}
		for k, v := range loaded {
			tokens[k] = v
		}
	}
	if *authTokens != "" {
		parsed, err := auth.ParseTokenSpec(*authTokens)
		if err != nil {
			log.Fatalf("parse auth tokens: %v", err)
		}
		for k, v := range parsed {
			tokens[k] = v
		}
	}

	syncCfg := syncrules.DefaultConfig()
	syncCfg.Enabled = *autoSync
	syncCfg.PanelCraftProjectID = *pcProject

	apiSrv := api.NewServer(st, bus, api.Options{
		BangDBToken: *bangdbToken,
		AuthTokens:  tokens,
		AutoSync:    &syncCfg,
	})
	apiSrv.Sync.Start(ctx)

	srv := &http.Server{
		Addr:    *addr,
		Handler: apiSrv,
	}

	scheme := "http"
	if *tlsCert != "" && *tlsKey != "" {
		scheme = "https"
	}

	go func() {
		log.Printf("KOrchestra Live Hub %s listening on %s://%s (db=%s, autosync=%v, auth=%v)",
			version, scheme, *addr, *dbPath, *autoSync, len(tokens) > 0)
		log.Printf("  Dashboard : %s://%s/", scheme, *addr)
		log.Printf("  BangDB API: %s://%s/bangdb/", scheme, *addr)
		log.Printf("  MCP Hub   : %s://%s/mcp/{pm|design|cae|elec|prog|sim|docs}", scheme, *addr)
		if *authAuto {
			keys := make([]string, 0, len(tokens))
			for k := range tokens {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			log.Printf("  Generated Department Bearer Tokens:")
			for _, k := range keys {
				log.Printf("    %-6s = %s", k, tokens[k])
			}
		}
		var listenErr error
		if scheme == "https" {
			listenErr = srv.ListenAndServeTLS(*tlsCert, *tlsKey)
		} else {
			listenErr = srv.ListenAndServe()
		}
		if listenErr != nil && listenErr != http.ErrServerClosed {
			log.Fatalf("listen: %v", listenErr)
		}
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	cancelRun()
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
}

func seedDemoProject(ctx context.Context, st *store.Store, bus *syncbus.Bus) error {
	prjs, err := st.ListProjects(ctx)
	if err != nil || len(prjs) > 0 {
		return err
	}
	prj, err := st.CreateProject(ctx, "PRJ-2026-CELL01", "로봇 조립 셀 자동화 라인", "https://github.com/MinaryHub/demo-cell01", map[string]any{
		"min_safety_factor": 2.0,
		"target_uph":        120,
		"max_collisions":    0,
	})
	if err != nil {
		return err
	}

	for _, req := range []store.PatchLayerRequest{
		{
			ProjectID: prj.ID, EntityUID: "ent:plc_panel_01", Kind: "panel", DisplayName: "메인 제어반 (vPLC)",
			DeptCode: "DESIGN", Layer: "mech",
			Patch: map[string]any{"position_mm": []int{0, 0, 0}, "size_mm": []int{800, 600, 2000}},
		},
		{
			ProjectID: prj.ID, EntityUID: "ent:cyl_stopper_01", Kind: "cylinder", DisplayName: "스토퍼 실린더 #1",
			DeptCode: "DESIGN", Layer: "mech",
			Patch: map[string]any{"stroke_mm": 50, "position_mm": []int{100, 200, 0}, "material": "SUS304"},
		},
	} {
		ev, err := st.PatchLayer(ctx, req)
		if err != nil {
			return err
		}
		bus.Publish(*ev)
	}
	return nil
}
