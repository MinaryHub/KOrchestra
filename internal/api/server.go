package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/MinaryHub/KOrchestra/internal/agentbridge"
	"github.com/MinaryHub/KOrchestra/internal/mcp"
	"github.com/MinaryHub/KOrchestra/internal/store"
	"github.com/MinaryHub/KOrchestra/internal/syncbus"
	"github.com/MinaryHub/KOrchestra/internal/syncrules"
	"github.com/MinaryHub/KOrchestra/internal/web"
	"github.com/knoxxr/bangdb/httpapi"
)

// Server wires HTTP REST, SSE Live Sync Bus, KAgent Bridge Broker, Auto-Sync Engine, Virtual MCP Hub, BangDB httpapi, and the embedded dashboard.
type Server struct {
	Store  *store.Store
	Bus    *syncbus.Bus
	Broker *agentbridge.Broker
	Sync   *syncrules.Engine
	MCP    *mcp.Hub
	mux    *http.ServeMux
}

// Options configures optional server integrations (such as BangDB HTTP API auth and Auto-Sync defaults).
type Options struct {
	BangDBToken string
	AutoSync    *syncrules.Config
}

// NewServer constructs a KOrchestra HTTP handler ready for net/http or httptest.
func NewServer(st *store.Store, bus *syncbus.Bus, opts Options) *Server {
	broker := agentbridge.NewBroker()
	hub := mcp.NewHub(st, bus)
	hub.SetBroker(broker)
	syncCfg := syncrules.DefaultConfig()
	if opts.AutoSync != nil {
		syncCfg = *opts.AutoSync
	}
	syncEng := syncrules.New(st, bus, broker, syncCfg)
	s := &Server{
		Store:  st,
		Bus:    bus,
		Broker: broker,
		Sync:   syncEng,
		MCP:    hub,
		mux:    http.NewServeMux(),
	}
	s.routes(opts)
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) routes(opts Options) {
	// Embedded Live Dashboard
	s.mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(web.IndexHTML)
	})

	// Health
	s.mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"status":      "ok",
			"subscribers": s.Bus.SubscriberCount(),
			"agents":      len(s.Broker.ListAgents()),
			"autosync":    s.Sync.Config().Enabled,
		})
	})

	// Mount BangDB native HTTP API & web console at /bangdb/ (directly compatible with BangDB.Manager)
	bdbHandler := httpapi.New(s.Store.DB(), httpapi.Options{
		Token:        opts.BangDBToken,
		AllowOrigins: []string{"*"},
	})
	s.mux.Handle("/bangdb/", http.StripPrefix("/bangdb", bdbHandler))

	// Virtual MCP Hub: department-scoped JSON-RPC 2.0 endpoints
	for _, dept := range []string{"pm", "design", "cae", "elec", "prog", "sim", "docs"} {
		s.mux.HandleFunc("/mcp/"+dept, s.MCP.ServeDeptHTTP(dept))
	}

	// Auto-Sync Orchestration Rules API
	s.mux.HandleFunc("/api/autosync", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"config":   s.Sync.Config(),
			"outcomes": s.Sync.RecentOutcomes(25),
		})
	})
	s.mux.HandleFunc("/api/autosync/config", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var cfg syncrules.Config
		if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		s.Sync.UpdateConfig(cfg)
		writeJSON(w, http.StatusOK, s.Sync.Config())
	})

	// KAgent workstation bridge endpoints
	s.mux.HandleFunc("/api/agents", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, s.Broker.ListAgents())
	})
	s.mux.HandleFunc("/api/agents/heartbeat", s.handleAgentHeartbeat)
	s.mux.HandleFunc("/api/agents/", s.handleAgentSubroute)

	// Departments
	s.mux.HandleFunc("/api/departments", func(w http.ResponseWriter, r *http.Request) {
		depts, err := s.Store.ListDepartments(r.Context())
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, depts)
	})

	// Projects
	s.mux.HandleFunc("/api/projects", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			list, err := s.Store.ListProjects(r.Context())
			if err != nil {
				writeErr(w, http.StatusInternalServerError, err)
				return
			}
			writeJSON(w, http.StatusOK, list)
		case http.MethodPost:
			var body struct {
				Code         string         `json:"code"`
				Name         string         `json:"name"`
				GitRepo      string         `json:"git_repo"`
				Requirements map[string]any `json:"requirements"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				writeErr(w, http.StatusBadRequest, err)
				return
			}
			p, err := s.Store.CreateProject(r.Context(), body.Code, body.Name, body.GitRepo, body.Requirements)
			if err != nil {
				writeErr(w, http.StatusConflict, err)
				return
			}
			writeJSON(w, http.StatusCreated, p)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})

	// Project sub-routes: /api/projects/{id}/context, /events, /delta, /entities
	s.mux.HandleFunc("/api/projects/", s.handleProjectSubroute)
}

func (s *Server) handleProjectSubroute(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/api/projects/")
	parts := strings.Split(strings.Trim(rest, "/"), "/")
	if len(parts) < 2 {
		http.NotFound(w, r)
		return
	}
	projectID, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("invalid project id"))
		return
	}

	switch parts[1] {
	case "context":
		ctxData, err := s.Store.BuildLiveReportContext(r.Context(), projectID)
		if err != nil {
			writeErr(w, http.StatusNotFound, err)
			return
		}
		writeJSON(w, http.StatusOK, ctxData)

	case "entities":
		list, err := s.Store.ListComposedEntities(r.Context(), projectID, false)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, list)

	case "delta":
		lastSeq, _ := strconv.ParseInt(r.URL.Query().Get("last_seq"), 10, 64)
		deltas, err := s.Store.DeltaSince(r.Context(), projectID, lastSeq)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, deltas)

	case "events":
		s.handleSSE(w, r, projectID)

	case "autosync":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		outcomes := s.Sync.ReconcileProject(r.Context(), projectID)
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "outcomes": outcomes})

	default:
		http.NotFound(w, r)
	}
}

// handleSSE streams missed delta patches (if last_seq is given) and then real-time TwinPatchEvents via SSE.
func (s *Server) handleSSE(w http.ResponseWriter, r *http.Request, projectID int64) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	// Subscribe BEFORE querying missed deltas so no event between query and subscribe is lost.
	ch, cancel := s.Bus.Subscribe(projectID, 64)
	defer cancel()

	var sentSeq int64
	if raw := r.URL.Query().Get("last_seq"); raw != "" {
		lastSeq, _ := strconv.ParseInt(raw, 10, 64)
		if deltas, err := s.Store.DeltaSince(r.Context(), projectID, lastSeq); err == nil {
			for _, ev := range deltas {
				b, _ := json.Marshal(ev)
				fmt.Fprintf(w, "id: %d\ndata: %s\n\n", ev.Seq, b)
				if ev.Seq > sentSeq {
					sentSeq = ev.Seq
				}
			}
			flusher.Flush()
		}
	}

	// Send initial comment so clients open immediately.
	fmt.Fprintf(w, ": connected project=%d\n\n", projectID)
	flusher.Flush()

	for {
		select {
		case <-r.Context().Done():
			return
		case ev, ok := <-ch:
			if !ok {
				return
			}
			if ev.Seq <= sentSeq {
				continue
			}
			b, _ := json.Marshal(ev)
			fmt.Fprintf(w, "id: %d\ndata: %s\n\n", ev.Seq, b)
			flusher.Flush()
			sentSeq = ev.Seq
		}
	}
}

func (s *Server) handleAgentHeartbeat(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var reg agentbridge.AgentRegistration
	if err := json.NewDecoder(r.Body).Decode(&reg); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if reg.AgentID == "" || reg.DeptCode == "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("agent_id and dept_code are required"))
		return
	}
	if reg.MemberID == 0 {
		if m, err := s.Store.GetDefaultMemberForDept(r.Context(), strings.ToUpper(reg.DeptCode)); err == nil {
			reg.MemberID = m.ID
		}
	}
	if reg.Status == "" {
		reg.Status = "online"
	}

	// Persist live workstation presence in BangDB USING memory table (agent_presence).
	appNames := make([]string, 0, len(reg.Apps))
	for _, a := range reg.Apps {
		appNames = append(appNames, fmt.Sprintf("%s(%s:%d)", a.Name, a.Transport, len(a.Tools)))
	}
	if reg.MemberID > 0 {
		_ = s.Store.HeartbeatAgent(r.Context(), reg.AgentID, reg.MemberID, reg.Hostname, reg.Status, appNames)
	}
	s.Broker.RegisterHeartbeat(reg)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "agent_id": reg.AgentID})
}

func (s *Server) handleAgentSubroute(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/api/agents/")
	parts := strings.Split(strings.Trim(rest, "/"), "/")
	if len(parts) < 2 {
		http.NotFound(w, r)
		return
	}
	agentID, action := parts[0], parts[1]

	switch action {
	case "commands":
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")

		ch, cancel := s.Broker.ConnectStream(agentID)
		defer cancel()

		fmt.Fprintf(w, ": kagent-connected id=%s\n\n", agentID)
		flusher.Flush()

		for {
			select {
			case <-r.Context().Done():
				return
			case cmd, ok := <-ch:
				if !ok {
					return
				}
				b, _ := json.Marshal(cmd)
				fmt.Fprintf(w, "id: %s\ndata: %s\n\n", cmd.CmdID, b)
				flusher.Flush()
			}
		}

	case "results":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var res agentbridge.CommandResult
		if err := json.NewDecoder(r.Body).Decode(&res); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		res.AgentID = agentID
		matched := s.Broker.Complete(res)
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "matched": matched})

	default:
		http.NotFound(w, r)
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, map[string]any{"error": err.Error()})
}
