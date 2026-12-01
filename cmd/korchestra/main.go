package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/MinaryHub/KOrchestra/internal/api"
	"github.com/MinaryHub/KOrchestra/internal/store"
	"github.com/MinaryHub/KOrchestra/internal/syncbus"
	"github.com/MinaryHub/KOrchestra/internal/syncrules"
)

func main() {
	dbPath := flag.String("db", "korchestra.db", "BangDB file path (or :memory:)")
	addr := flag.String("addr", "127.0.0.1:8070", "HTTP listen address")
	bangdbToken := flag.String("bangdb-token", "", "Optional Bearer token for /bangdb/ HTTP API")
	demo := flag.Bool("demo", false, "Seed a sample multi-department automation cell project if none exists")
	autoSync := flag.Bool("autosync", true, "Enable live Auto-Sync Rules (DESIGN -> PanelCraft AI / KYNEX)")
	pcProject := flag.String("panelcraft-project", "", "Optional target PanelCraft AI project ID (auto-discovers if empty)")
	flag.Parse()

	ctx, cancelRun := context.WithCancel(context.Background())
	defer cancelRun()

	st, err := store.Open(ctx, *dbPath)
	if err != nil {
		log.Fatalf("store open: %v", err)
	}
	defer st.Close()

	if err := st.SeedDefaultOrg(ctx); err != nil {
		log.Fatalf("seed org: %v", err)
	}

	bus := syncbus.New()
	if *demo {
		if err := seedDemoProject(ctx, st, bus); err != nil {
			log.Fatalf("seed demo: %v", err)
		}
	}

	syncCfg := syncrules.DefaultConfig()
	syncCfg.Enabled = *autoSync
	syncCfg.PanelCraftProjectID = *pcProject

	apiSrv := api.NewServer(st, bus, api.Options{
		BangDBToken: *bangdbToken,
		AutoSync:    &syncCfg,
	})
	apiSrv.Sync.Start(ctx)

	srv := &http.Server{
		Addr:    *addr,
		Handler: apiSrv,
	}

	go func() {
		log.Printf("KOrchestra Live Hub listening on http://%s (db=%s, autosync=%v)", *addr, *dbPath, *autoSync)
		log.Printf("  Dashboard : http://%s/", *addr)
		log.Printf("  BangDB API: http://%s/bangdb/", *addr)
		log.Printf("  MCP Hub   : http://%s/mcp/{pm|design|cae|elec|prog|sim|docs}", *addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen: %v", err)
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

	// Design places PLC panel + Stopper Cylinder #1 (Zero-Copy entities)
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
