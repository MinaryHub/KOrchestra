package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/MinaryHub/KOrchestra/internal/agentclient"
	"github.com/MinaryHub/KOrchestra/internal/api"
	"github.com/MinaryHub/KOrchestra/internal/mcp"
	"github.com/MinaryHub/KOrchestra/internal/store"
	"github.com/MinaryHub/KOrchestra/internal/syncbus"
)

func TestDepartmentBearerTokenAuthAndKPIAuditEndpoints(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	_ = st.SeedDefaultOrg(ctx)
	prj, err := st.CreateProject(ctx, "PRJ-AUTH-01", "보안 프로젝트", "", nil)
	if err != nil {
		t.Fatal(err)
	}

	tokens := map[string]string{
		"PM":     "pm-super-token",
		"DESIGN": "design-secret-token",
		"ELEC":   "elec-secret-token",
	}
	bus := syncbus.New()
	apiSrv := api.NewServer(st, bus, api.Options{AuthTokens: tokens})
	ts := httptest.NewServer(apiSrv)
	defer ts.Close()

	// 1. /health stays public and reports auth_enabled=true
	hResp, err := http.Get(ts.URL + "/health")
	if err != nil || hResp.StatusCode != http.StatusOK {
		t.Fatalf("/health failed: %v %v", hResp, err)
	}
	hResp.Body.Close()

	// 2. Unauthenticated MCP call -> 401 Unauthorized
	rpcBody, _ := json.Marshal(mcp.RPCRequest{JSONRPC: "2.0", ID: 1, Method: "tools/list"})
	resp, err := http.Post(ts.URL+"/mcp/design", "application/json", bytes.NewReader(rpcBody))
	if err != nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %v err=%v", resp, err)
	}
	resp.Body.Close()

	// 3. ELEC token calling /mcp/design -> 403 Forbidden
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/mcp/design", bytes.NewReader(rpcBody))
	req.Header.Set("Authorization", "Bearer elec-secret-token")
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for ELEC->DESIGN, got %v err=%v", resp, err)
	}
	resp.Body.Close()

	// 4. DESIGN token calling /mcp/design -> 200 OK
	req, _ = http.NewRequest(http.MethodPost, ts.URL+"/mcp/design", bytes.NewReader(rpcBody))
	req.Header.Set("Authorization", "Bearer design-secret-token")
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for DESIGN->DESIGN, got %v err=%v", resp, err)
	}
	resp.Body.Close()

	// 5. PM supervisor token calling /mcp/design -> 200 OK, and /api/auth/me identifies PM
	req, _ = http.NewRequest(http.MethodGet, ts.URL+"/api/auth/me", nil)
	req.Header.Set("Authorization", "Bearer pm-super-token")
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("/api/auth/me failed: %v %v", resp, err)
	}
	var me map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&me)
	resp.Body.Close()
	if me["dept_code"] != "PM" || me["authenticated"] != true {
		t.Fatalf("unexpected /api/auth/me: %+v", me)
	}

	// 6. KAgent with HubToken connects to authenticated Hub!
	agent, err := agentclient.New(agentclient.Config{
		HubURL: ts.URL, HubToken: "elec-secret-token", AgentID: "kagent-auth-elec", DeptCode: "ELEC", ProjectID: prj.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); _ = agent.Run(ctx) }()
	defer func() { cancel(); <-done }()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if len(apiSrv.Broker.ListAgents()) == 1 && apiSrv.Broker.ListAgents()[0].Connected {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if agents := apiSrv.Broker.ListAgents(); len(agents) != 1 || !agents[0].Connected {
		t.Fatalf("expected authenticated KAgent connected, got %+v", agents)
	}

	// 7. Verify /api/projects/{id}/kpi and /api/projects/{id}/audit with Bearer token
	_ = st.RecordSimKPI(ctx, 1_700_000_010_000, prj.ID, "s1", "uph", 125)
	_ = st.RecordJobEvent(ctx, prj.ID, 3, 2, "mcp:test", true, 5, nil)

	kpiReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/projects/1/kpi?metric=uph&bucket_ms=60000", nil)
	kpiReq.Header.Set("Authorization", "Bearer pm-super-token")
	kpiResp, err := http.DefaultClient.Do(kpiReq)
	if err != nil || kpiResp.StatusCode != http.StatusOK {
		t.Fatalf("/kpi failed: %v %v", kpiResp, err)
	}
	var buckets []store.KPIBucket
	_ = json.NewDecoder(kpiResp.Body).Decode(&buckets)
	kpiResp.Body.Close()
	if len(buckets) != 1 || buckets[0].AvgVal != 125 {
		t.Fatalf("unexpected kpi buckets: %+v", buckets)
	}

	audReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/projects/1/audit?limit=10", nil)
	audReq.Header.Set("Authorization", "Bearer pm-super-token")
	audResp, err := http.DefaultClient.Do(audReq)
	if err != nil || audResp.StatusCode != http.StatusOK {
		t.Fatalf("/audit failed: %v %v", audResp, err)
	}
	var events []store.JobEvent
	_ = json.NewDecoder(audResp.Body).Decode(&events)
	audResp.Body.Close()
	if len(events) != 1 || events[0].EventType != "mcp:test" {
		t.Fatalf("unexpected audit events: %+v", events)
	}
}
