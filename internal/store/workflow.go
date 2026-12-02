package store

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/knoxxr/bangdb"
)

// ChangeRequest represents an ECO / NCR / IO_CHANGE ticket across departments.
type ChangeRequest struct {
	ID           int64           `json:"id"`
	ProjectID    int64           `json:"project_id"`
	Kind         string          `json:"kind"`     // ECO | NCR | IO_CHANGE
	Severity     string          `json:"severity"` // blocker | major | minor
	FromDeptID   int64           `json:"from_dept_id"`
	FromDeptCode string          `json:"from_dept_code,omitempty"`
	ToDeptID     int64           `json:"to_dept_id"`
	ToDeptCode   string          `json:"to_dept_code,omitempty"`
	TargetEntity string          `json:"target_entity,omitempty"`
	Title        string          `json:"title"`
	Payload      json.RawMessage `json:"payload"`
	Status       string          `json:"status"`
	CreatedBy    int64           `json:"created_by"`
	CreatedAt    int64           `json:"created_at"`
}

// StageGate tracks one of the 4 quality gates for a project.
type StageGate struct {
	ID         int64           `json:"id"`
	ProjectID  int64           `json:"project_id"`
	GateNo     int             `json:"gate_no"`
	Status     string          `json:"status"`
	ApprovedBy *int64          `json:"approved_by,omitempty"`
	ApprovedAt *int64          `json:"approved_at,omitempty"`
	Summary    json.RawMessage `json:"summary"`
}

// AgentPresence represents a live KAgent or AI worker stored in BangDB USING memory.
type AgentPresence struct {
	AgentID    string   `json:"agent_id"`
	MemberID   int64    `json:"member_id"`
	Hostname   string   `json:"hostname"`
	ToolsReady []string `json:"tools_ready"`
	Status     string   `json:"status"`
	LastSeenTS int64    `json:"last_seen_ts"`
}

// KPIBucket holds time_bucket aggregated simulation KPI metrics from sim_kpi_ts.
type KPIBucket struct {
	BucketMS int64   `json:"bucket_ms"`
	Metric   string  `json:"metric"`
	AvgVal   float64 `json:"avg_val"`
	MinVal   float64 `json:"min_val"`
	MaxVal   float64 `json:"max_val"`
	Samples  int64   `json:"samples"`
}

// JobEvent is an audited orchestration/MCP call entry stored in job_events_ts.
type JobEvent struct {
	TS         int64           `json:"ts"`
	ProjectID  int64           `json:"project_id"`
	DeptID     int64           `json:"dept_id"`
	ActorID    int64           `json:"actor_id"`
	EventType  string          `json:"event_type"`
	OK         bool            `json:"ok"`
	DurationMS int64           `json:"duration_ms"`
	Detail     json.RawMessage `json:"detail"`
}

// CreateProject creates a project and initializes its 4 Stage-Gates (Gate 1 ready, 2..4 locked).
func (s *Store) CreateProject(ctx context.Context, code, name, gitRepo string, reqs map[string]any) (*Project, error) {
	reqBytes, err := json.Marshal(reqs)
	if err != nil {
		return nil, err
	}
	if len(reqBytes) == 0 || string(reqBytes) == "null" {
		reqBytes = []byte("{}")
	}
	ts := nowMillis()
	var p Project
	err = s.db.Update(func(tx *bangdb.Tx) error {
		res, err := tx.ExecContext(ctx,
			`INSERT INTO projects (code, name, git_repo, status, current_gate, latest_seq, requirements, created_at)
			 VALUES (?, ?, ?, 'active', 1, 0, ?, ?)`,
			code, name, gitRepo, string(reqBytes), ts,
		)
		if err != nil {
			return err
		}
		pid := res.LastInsertID
		for g := 1; g <= 4; g++ {
			st := "locked"
			if g == 1 {
				st = "ready"
			}
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO stage_gates (project_id, gate_no, status) VALUES (?, ?, ?)`,
				pid, g, st,
			); err != nil {
				return err
			}
		}
		p = Project{
			ID:           pid,
			Code:         code,
			Name:         name,
			GitRepo:      gitRepo,
			Status:       "active",
			CurrentGate:  1,
			LatestSeq:    0,
			Requirements: reqBytes,
			CreatedAt:    ts,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &p, nil
}

// GetProject fetches a project by ID.
func (s *Store) GetProject(ctx context.Context, projectID int64) (*Project, error) {
	var p Project
	var raw string
	err := s.db.QueryRowContext(ctx,
		`SELECT id, code, name, git_repo, status, current_gate, latest_seq, requirements, created_at
		   FROM projects WHERE id = ?`, projectID,
	).Scan(&p.ID, &p.Code, &p.Name, &p.GitRepo, &p.Status, &p.CurrentGate, &p.LatestSeq, &raw, &p.CreatedAt)
	if err != nil {
		return nil, ErrNotFound
	}
	p.Requirements = json.RawMessage(raw)
	return &p, nil
}

// ListProjects returns all projects ordered by newest first.
func (s *Store) ListProjects(ctx context.Context) ([]Project, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, code, name, git_repo, status, current_gate, latest_seq, requirements, created_at
		   FROM projects ORDER BY id DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Project
	for rows.Next() {
		var p Project
		var raw string
		if err := rows.Scan(&p.ID, &p.Code, &p.Name, &p.GitRepo, &p.Status, &p.CurrentGate, &p.LatestSeq, &raw, &p.CreatedAt); err != nil {
			return nil, err
		}
		p.Requirements = json.RawMessage(raw)
		out = append(out, p)
	}
	return out, rows.Err()
}

// OpenChangeRequest files an ECO, NCR, or IO_CHANGE ticket from one department to another.
func (s *Store) OpenChangeRequest(ctx context.Context, projectID int64, kind, severity, fromDeptCode, toDeptCode, targetEntity, title string, payload map[string]any) (*ChangeRequest, error) {
	fromDept, err := s.GetDepartmentByCode(ctx, fromDeptCode)
	if err != nil {
		return nil, err
	}
	toDept, err := s.GetDepartmentByCode(ctx, toDeptCode)
	if err != nil {
		return nil, err
	}
	actor, err := s.GetDefaultMemberForDept(ctx, fromDeptCode)
	if err != nil {
		return nil, err
	}
	pBytes, _ := json.Marshal(payload)
	if len(pBytes) == 0 || string(pBytes) == "null" {
		pBytes = []byte("{}")
	}
	var target any
	if targetEntity != "" {
		target = targetEntity
	}
	ts := nowMillis()
	res, err := s.db.ExecContext(ctx,
		`INSERT INTO change_requests (project_id, kind, severity, from_dept_id, to_dept_id, target_entity, title, payload, status, created_by, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'open', ?, ?)`,
		projectID, kind, severity, fromDept.ID, toDept.ID, target, title, string(pBytes), actor.ID, ts,
	)
	if err != nil {
		return nil, err
	}
	return &ChangeRequest{
		ID:           res.LastInsertID,
		ProjectID:    projectID,
		Kind:         kind,
		Severity:     severity,
		FromDeptID:   fromDept.ID,
		FromDeptCode: fromDept.Code,
		ToDeptID:     toDept.ID,
		ToDeptCode:   toDept.Code,
		TargetEntity: targetEntity,
		Title:        title,
		Payload:      pBytes,
		Status:       "open",
		CreatedBy:    actor.ID,
		CreatedAt:    ts,
	}, nil
}

// UpdateChangeRequestStatus transitions an ECO/NCR ticket (open -> in_review -> resolved -> verified -> closed).
func (s *Store) UpdateChangeRequestStatus(ctx context.Context, crID int64, status string) error {
	res, err := s.db.ExecContext(ctx, `UPDATE change_requests SET status = ? WHERE id = ?`, status, crID)
	if err != nil {
		return err
	}
	if res.RowsAffected == 0 {
		return ErrNotFound
	}
	return nil
}

// ListChangeRequests returns ECO/NCR tickets for a project.
func (s *Store) ListChangeRequests(ctx context.Context, projectID int64) ([]ChangeRequest, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT c.id, c.project_id, c.kind, c.severity, c.from_dept_id, df.code, c.to_dept_id, dt.code,
		       COALESCE(c.target_entity, ''), c.title, c.payload, c.status, c.created_by, c.created_at
		  FROM change_requests c
		  JOIN departments df ON df.id = c.from_dept_id
		  JOIN departments dt ON dt.id = c.to_dept_id
		 WHERE c.project_id = ?
		 ORDER BY c.id DESC`, projectID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ChangeRequest
	for rows.Next() {
		var cr ChangeRequest
		var raw string
		if err := rows.Scan(&cr.ID, &cr.ProjectID, &cr.Kind, &cr.Severity, &cr.FromDeptID, &cr.FromDeptCode,
			&cr.ToDeptID, &cr.ToDeptCode, &cr.TargetEntity, &cr.Title, &raw, &cr.Status, &cr.CreatedBy, &cr.CreatedAt); err != nil {
			return nil, err
		}
		cr.Payload = json.RawMessage(raw)
		out = append(out, cr)
	}
	return out, rows.Err()
}

// ListDeptTreeOpenChangeRequests uses BangDB's CREATE CLOSURE (dept_tree) so a head department
// (e.g. "ENG" or "PM") sees all open tickets across every subordinate department in 1 query.
func (s *Store) ListDeptTreeOpenChangeRequests(ctx context.Context, projectID int64, headDeptCode string) ([]ChangeRequest, error) {
	head, err := s.GetDepartmentByCode(ctx, headDeptCode)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT c.id, c.project_id, c.kind, c.severity, c.from_dept_id, df.code, c.to_dept_id, dt.code,
		       COALESCE(c.target_entity, ''), c.title, c.payload, c.status, c.created_by, c.created_at
		  FROM change_requests c
		  JOIN dept_tree t    ON t.des = c.to_dept_id
		  JOIN departments df ON df.id = c.from_dept_id
		  JOIN departments dt ON dt.id = c.to_dept_id
		 WHERE c.project_id = ?
		   AND t.anc = ?
		   AND c.status NOT IN ('verified', 'closed')
		 ORDER BY c.severity, c.id DESC`, projectID, head.ID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ChangeRequest
	for rows.Next() {
		var cr ChangeRequest
		var raw string
		if err := rows.Scan(&cr.ID, &cr.ProjectID, &cr.Kind, &cr.Severity, &cr.FromDeptID, &cr.FromDeptCode,
			&cr.ToDeptID, &cr.ToDeptCode, &cr.TargetEntity, &cr.Title, &raw, &cr.Status, &cr.CreatedBy, &cr.CreatedAt); err != nil {
			return nil, err
		}
		cr.Payload = json.RawMessage(raw)
		out = append(out, cr)
	}
	return out, rows.Err()
}

// ApproveGate attempts to approve a Stage-Gate. BangDB's trg_gate_block_open_ncr trigger
// automatically aborts the transaction if any blocker NCR/ECO or stale artifact exists.
func (s *Store) ApproveGate(ctx context.Context, projectID int64, gateNo int, approverDeptCode string, summary map[string]any) error {
	actor, err := s.GetDefaultMemberForDept(ctx, approverDeptCode)
	if err != nil {
		return err
	}
	sBytes, _ := json.Marshal(summary)
	if len(sBytes) == 0 || string(sBytes) == "null" {
		sBytes = []byte("{}")
	}
	ts := nowMillis()
	return s.db.Update(func(tx *bangdb.Tx) error {
		if _, err := tx.ExecContext(ctx,
			`UPDATE stage_gates SET status = 'approved', approved_by = ?, approved_at = ?, summary = ?
			  WHERE project_id = ? AND gate_no = ?`,
			actor.ID, ts, string(sBytes), projectID, gateNo,
		); err != nil {
			return err
		}
		if gateNo < 4 {
			if _, err := tx.ExecContext(ctx,
				`UPDATE stage_gates SET status = 'ready' WHERE project_id = ? AND gate_no = ? AND status = 'locked'`,
				projectID, gateNo+1,
			); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx,
				`UPDATE projects SET current_gate = ? WHERE id = ? AND current_gate <= ?`,
				gateNo+1, projectID, gateNo,
			); err != nil {
				return err
			}
		}
		return nil
	})
}

// ListGates returns the 4 stage gates for a project.
func (s *Store) ListGates(ctx context.Context, projectID int64) ([]StageGate, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, project_id, gate_no, status, approved_by, approved_at, summary
		   FROM stage_gates WHERE project_id = ? ORDER BY gate_no`, projectID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []StageGate
	for rows.Next() {
		var g StageGate
		var approvedByRaw, approvedAtRaw any
		var raw string
		if err := rows.Scan(&g.ID, &g.ProjectID, &g.GateNo, &g.Status, &approvedByRaw, &approvedAtRaw, &raw); err != nil {
			return nil, err
		}
		g.ApprovedBy = anyInt64Ptr(approvedByRaw)
		g.ApprovedAt = anyInt64Ptr(approvedAtRaw)
		g.Summary = json.RawMessage(raw)
		out = append(out, g)
	}
	return out, rows.Err()
}

// RegisterArtifact registers a file artifact in the DAG tracker.
func (s *Store) RegisterArtifact(ctx context.Context, projectID int64, deptCode, tool, kind, logicalKey string) (int64, error) {
	dept, err := s.GetDepartmentByCode(ctx, deptCode)
	if err != nil {
		return 0, err
	}
	res, err := s.db.ExecContext(ctx,
		`INSERT INTO artifacts (project_id, owner_dept_id, tool, kind, logical_key) VALUES (?, ?, ?, ?, ?)`,
		projectID, dept.ID, tool, kind, logicalKey,
	)
	if err != nil {
		return 0, err
	}
	return res.LastInsertID, nil
}

// AddArtifactDep adds a directed dependency edge (downstream depends on upstream).
// BangDB's CREATE CLOSURE artifact_dag automatically rejects cycles!
func (s *Store) AddArtifactDep(ctx context.Context, downstreamID, upstreamID int64) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO artifact_deps (downstream_id, upstream_id) VALUES (?, ?)`,
		downstreamID, upstreamID,
	)
	return err
}

// PublishArtifactRelease records an immutable release and triggers BangDB's trg_release_mark_stale
// to mark all downstream artifacts in artifact_dag as is_stale = 1 automatically.
func (s *Store) PublishArtifactRelease(ctx context.Context, artifactID int64, rev int, tag, contentHash, deptCode string, metrics map[string]any) error {
	actor, err := s.GetDefaultMemberForDept(ctx, deptCode)
	if err != nil {
		return err
	}
	mBytes, _ := json.Marshal(metrics)
	if len(mBytes) == 0 || string(mBytes) == "null" {
		mBytes = []byte("{}")
	}
	_, err = s.db.ExecContext(ctx,
		`INSERT INTO artifact_releases (artifact_id, rev, tag, content_hash, published_by, metrics, status, published_at)
		 VALUES (?, ?, ?, ?, ?, ?, 'published', ?)`,
		artifactID, rev, tag, contentHash, actor.ID, string(mBytes), nowMillis(),
	)
	return err
}

// ArtifactStatus summarizes an artifact's current revision and stale flag.
type ArtifactStatus struct {
	ID         int64  `json:"id"`
	DeptCode   string `json:"dept_code"`
	Tool       string `json:"tool"`
	LogicalKey string `json:"logical_key"`
	LatestRev  int    `json:"latest_rev"`
	IsStale    bool   `json:"is_stale"`
}

// QueryDownstreamArtifacts queries BangDB's artifact_dag closure table for all artifacts impacted by upstreamID.
func (s *Store) QueryDownstreamArtifacts(ctx context.Context, upstreamID int64) ([]ArtifactStatus, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT a.id, d.code, a.tool, a.logical_key, a.latest_rev, a.is_stale
		  FROM artifact_dag g
		  JOIN artifacts a   ON a.id = g.des
		  JOIN departments d ON d.id = a.owner_dept_id
		 WHERE g.anc = ? AND g.depth > 0
		 ORDER BY g.depth, a.id`, upstreamID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ArtifactStatus
	for rows.Next() {
		var st ArtifactStatus
		var stale int
		if err := rows.Scan(&st.ID, &st.DeptCode, &st.Tool, &st.LogicalKey, &st.LatestRev, &stale); err != nil {
			return nil, err
		}
		st.IsStale = stale == 1
		out = append(out, st)
	}
	return out, rows.Err()
}

// HeartbeatAgent upserts a KAgent's live status in BangDB's USING memory table.
func (s *Store) HeartbeatAgent(ctx context.Context, agentID string, memberID int64, hostname, status string, toolsReady []string) error {
	tBytes, _ := json.Marshal(toolsReady)
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO agent_presence (agent_id, member_id, hostname, tools_ready, status, last_seen_ts)
		 VALUES (?, ?, ?, ?, ?, ?)
		 ON CONFLICT (agent_id) DO UPDATE SET hostname = excluded.hostname, tools_ready = excluded.tools_ready, status = excluded.status, last_seen_ts = excluded.last_seen_ts`,
		agentID, memberID, hostname, string(tBytes), status, nowMillis(),
	)
	return err
}

// ListAgents returns all live agents from the USING memory table.
func (s *Store) ListAgents(ctx context.Context) ([]AgentPresence, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT agent_id, member_id, hostname, tools_ready, status, last_seen_ts FROM agent_presence ORDER BY agent_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AgentPresence
	for rows.Next() {
		var a AgentPresence
		var raw string
		if err := rows.Scan(&a.AgentID, &a.MemberID, &a.Hostname, &raw, &a.Status, &a.LastSeenTS); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(raw), &a.ToolsReady)
		out = append(out, a)
	}
	return out, rows.Err()
}

// RecordSimKPI appends a simulation KPI datapoint into BangDB's USING timeseries table.
func (s *Store) RecordSimKPI(ctx context.Context, ts, projectID int64, sessionID, metric string, val float64) error {
	if ts == 0 {
		ts = nowMillis()
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO sim_kpi_ts (ts, project_id, session_id, metric, val) VALUES (?, ?, ?, ?, ?)`,
		ts, projectID, sessionID, metric, val,
	)
	return err
}

// RecordPLCSignal appends a virtual commissioning I/O signal sample into BangDB's USING timeseries table.
func (s *Store) RecordPLCSignal(ctx context.Context, ts, projectID int64, sessionID, tagName string, val float64) error {
	if ts == 0 {
		ts = nowMillis()
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO plc_signal_ts (ts, project_id, session_id, tag_name, val) VALUES (?, ?, ?, ?, ?)`,
		ts, projectID, sessionID, tagName, val,
	)
	return err
}

// RecordJobEvent appends an audited MCP/orchestration event into job_events_ts.
func (s *Store) RecordJobEvent(ctx context.Context, projectID, deptID, actorID int64, eventType string, ok bool, durationMS int64, detail map[string]any) error {
	dBytes, _ := json.Marshal(detail)
	if len(dBytes) == 0 || string(dBytes) == "null" {
		dBytes = []byte("{}")
	}
	okInt := 0
	if ok {
		okInt = 1
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO job_events_ts (ts, project_id, dept_id, actor_id, event_type, ok, duration_ms, detail)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		nowMillis(), projectID, deptID, actorID, eventType, okInt, durationMS, string(dBytes),
	)
	return err
}

// QueryKPIBuckets aggregates sim_kpi_ts using BangDB's native time_bucket() function.
func (s *Store) QueryKPIBuckets(ctx context.Context, projectID int64, metric string, bucketMS int64) ([]KPIBucket, error) {
	if bucketMS <= 0 {
		bucketMS = 60_000
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT time_bucket(?, ts) AS b, metric, avg(val), min(val), max(val), count(*)
		  FROM sim_kpi_ts
		 WHERE project_id = ? AND metric = ?
		 GROUP BY b, metric
		 ORDER BY b`, bucketMS, projectID, metric)
	if err != nil {
		return nil, fmt.Errorf("query kpi buckets: %w", err)
	}
	defer rows.Close()
	var out []KPIBucket
	for rows.Next() {
		var b KPIBucket
		if err := rows.Scan(&b.BucketMS, &b.Metric, &b.AvgVal, &b.MinVal, &b.MaxVal, &b.Samples); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// QueryRecentJobEvents returns recent audited MCP/workflow events from job_events_ts.
func (s *Store) QueryRecentJobEvents(ctx context.Context, projectID int64, limit int) ([]JobEvent, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT ts, project_id, dept_id, actor_id, event_type, ok, duration_ms, detail
		  FROM job_events_ts
		 WHERE project_id = ?
		 ORDER BY ts DESC
		 LIMIT ?`, projectID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []JobEvent
	for rows.Next() {
		var ev JobEvent
		var okInt int
		var raw string
		if err := rows.Scan(&ev.TS, &ev.ProjectID, &ev.DeptID, &ev.ActorID, &ev.EventType, &okInt, &ev.DurationMS, &raw); err != nil {
			return nil, err
		}
		ev.OK = okInt == 1
		ev.Detail = json.RawMessage(raw)
		out = append(out, ev)
	}
	return out, rows.Err()
}

// PLCSignalPoint is one timestamped I/O waveform sample from plc_signal_ts (KScope).
type PLCSignalPoint struct {
	TS        int64   `json:"ts"`
	SessionID string  `json:"session_id"`
	TagName   string  `json:"tag_name"`
	Val       float64 `json:"val"`
}

// QueryPLCSignals returns recent virtual commissioning I/O signal samples from BangDB USING timeseries.
func (s *Store) QueryPLCSignals(ctx context.Context, projectID int64, tagName string, limit int) ([]PLCSignalPoint, error) {
	if limit <= 0 || limit > 2000 {
		limit = 200
	}
	var rows *bangdb.Rows
	var err error
	if tagName != "" {
		rows, err = s.db.QueryContext(ctx, `
			SELECT ts, session_id, tag_name, val
			  FROM plc_signal_ts
			 WHERE project_id = ? AND tag_name = ?
			 ORDER BY ts DESC
			 LIMIT ?`, projectID, tagName, limit)
	} else {
		rows, err = s.db.QueryContext(ctx, `
			SELECT ts, session_id, tag_name, val
			  FROM plc_signal_ts
			 WHERE project_id = ?
			 ORDER BY ts DESC
			 LIMIT ?`, projectID, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PLCSignalPoint
	for rows.Next() {
		var pt PLCSignalPoint
		if err := rows.Scan(&pt.TS, &pt.SessionID, &pt.TagName, &pt.Val); err != nil {
			return nil, err
		}
		out = append(out, pt)
	}
	// Reverse to chronological ascending order for waveform plotting.
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out, rows.Err()
}

// BuildLiveReportContext compiles a zero-copy, always-fresh JSON context for Kite-Writer
// combining project metadata, composed entities (all layers), unwired gaps, ECO/NCRs, and Stage-Gates.
func (s *Store) BuildLiveReportContext(ctx context.Context, projectID int64) (map[string]any, error) {
	prj, err := s.GetProject(ctx, projectID)
	if err != nil {
		return nil, err
	}
	entities, err := s.ListComposedEntities(ctx, projectID, false)
	if err != nil {
		return nil, err
	}
	unwired, err := s.QueryUnwiredDevices(ctx, projectID)
	if err != nil {
		return nil, err
	}
	crs, err := s.ListChangeRequests(ctx, projectID)
	if err != nil {
		return nil, err
	}
	gates, err := s.ListGates(ctx, projectID)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"project":         prj,
		"entities":        entities,
		"unwired_devices": unwired,
		"change_requests": crs,
		"stage_gates":     gates,
		"generated_at":    nowMillis(),
	}, nil
}
