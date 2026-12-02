package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/knoxxr/bangdb"
)

var (
	ErrForbiddenLayer = errors.New("department does not have write permission for this layer")
	ErrNotFound       = errors.New("record not found")
)

// Store wraps an embedded BangDB instance for KOrchestra Live Hub.
type Store struct {
	db *bangdb.DB
}

// OpenOptions configures optional BangDB storage features such as AES-256-XTS encryption.
type OpenOptions struct {
	EncryptionKey []byte // optional 32-byte AES-256-XTS key
}

// Open opens (or creates) a BangDB database at path (or ":memory:") and runs migrations.
func Open(ctx context.Context, path string) (*Store, error) {
	return OpenWithOptions(ctx, path, OpenOptions{})
}

// OpenWithOptions opens BangDB with optional AES-256-XTS encryption and runs migrations.
func OpenWithOptions(ctx context.Context, path string, opts OpenOptions) (*Store, error) {
	var bOpts *bangdb.Options
	if len(opts.EncryptionKey) > 0 {
		bOpts = &bangdb.Options{EncryptionKey: opts.EncryptionKey}
	}
	db, err := bangdb.OpenWithOptions(path, bOpts)
	if err != nil {
		return nil, fmt.Errorf("open bangdb: %w", err)
	}
	if _, err := db.Migrate(ctx, Migrations()); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrate bangdb: %w", err)
	}
	return &Store{db: db}, nil
}

// Backup writes a consistent online snapshot of BangDB to destPath without downtime.
func (s *Store) Backup(ctx context.Context, destPath string) error {
	return s.db.BackupContext(ctx, destPath)
}

// DB exposes the underlying *bangdb.DB (e.g. for httpapi.New or replication.NewPrimary).
func (s *Store) DB() *bangdb.DB {
	return s.db
}

// Close closes the underlying BangDB database.
func (s *Store) Close() error {
	return s.db.Close()
}

// Department represents an organizational unit in KOrchestra.
type Department struct {
	ID         int64    `json:"id"`
	Code       string   `json:"code"`
	Name       string   `json:"name"`
	ParentID   *int64   `json:"parent_id,omitempty"`
	OwnedLayer string   `json:"owned_layer,omitempty"`
	ToolSuite  []string `json:"tool_suite"`
}

// Member represents a human engineer or an AI MCP agent assigned to a department.
type Member struct {
	ID          int64  `json:"id"`
	DeptID      int64  `json:"dept_id"`
	DeptCode    string `json:"dept_code,omitempty"`
	Kind        string `json:"kind"` // human | ai_agent
	Name        string `json:"name"`
	Email       string `json:"email,omitempty"`
	Role        string `json:"role"` // pm | dept_head | engineer | reviewer | worker
	MCPEndpoint string `json:"mcp_endpoint,omitempty"`
	Active      bool   `json:"active"`
}

// Project represents an orchestrated multi-department engineering project.
type Project struct {
	ID           int64           `json:"id"`
	Code         string          `json:"code"`
	Name         string          `json:"name"`
	GitRepo      string          `json:"git_repo"`
	Status       string          `json:"status"`
	CurrentGate  int             `json:"current_gate"`
	LatestSeq    int64           `json:"latest_seq"`
	Requirements json.RawMessage `json:"requirements"`
	CreatedAt    int64           `json:"created_at"`
}

// SeedDefaultOrg initializes the standard engineering department hierarchy
// (HQ/PM -> Engineering -> Design, CAE, Electrical, Programming, Simulation, Docs)
// and a default member/AI-worker per department if not already seeded.
func (s *Store) SeedDefaultOrg(ctx context.Context) error {
	var count int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM departments`).Scan(&count); err != nil {
		return err
	}
	if count > 0 {
		return nil
	}
	return s.db.Update(func(tx *bangdb.Tx) error {
		type deptSeed struct {
			id         int64
			code       string
			name       string
			parentID   any
			ownedLayer any
			tools      string
		}
		depts := []deptSeed{
			{1, "PM", "PM / 사업관리 부서", nil, nil, `["KOrchestra","Kite-Writer"]`},
			{2, "ENG", "엔지니어링 본부", int64(1), nil, `[]`},
			{3, "DESIGN", "기구설계 부서", int64(2), "mech", `["Kreate"]`},
			{4, "CAE", "구조해석 부서", int64(2), "cae", `["KStruct"]`},
			{5, "ELEC", "전장설계 부서", int64(2), "elec", `["PanelCraft","ezBoard"]`},
			{6, "PROG", "제어·프로그래밍 부서", int64(2), "ctrl", `["FactoryBuilder","vPLC"]`},
			{7, "SIM", "시뮬레이션 부서", int64(2), "sim", `["KYNEX","RobotEmulator"]`},
			{8, "DOCS", "문서화·기술자료 부서", int64(1), "doc", `["Kite-Writer"]`},
		}
		for _, d := range depts {
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO departments (id, code, name, parent_id, owned_layer, tool_suite) VALUES (?, ?, ?, ?, ?, ?)`,
				d.id, d.code, d.name, d.parentID, d.ownedLayer, d.tools,
			); err != nil {
				return fmt.Errorf("seed dept %s: %w", d.code, err)
			}
		}

		type memberSeed struct {
			id     int64
			deptID int64
			kind   string
			name   string
			email  string
			role   string
			mcp    string
		}
		members := []memberSeed{
			{1, 1, "human", "PM 총괄", "pm@minaryhub.local", "pm", ""},
			{2, 3, "human", "기구설계 담당 (Kreate)", "design@minaryhub.local", "dept_head", "mcp://kreate"},
			{3, 4, "ai_agent", "구조해석 에이전트 (KStruct)", "cae-bot@minaryhub.local", "worker", "mcp://kstruct"},
			{4, 5, "human", "전장설계 담당 (PanelCraft AI)", "elec@minaryhub.local", "dept_head", "mcp://panelcraft"},
			{5, 6, "human", "제어개발 담당 (FactoryBuilder/vPLC)", "prog@minaryhub.local", "dept_head", "mcp://vplc"},
			{6, 7, "human", "시뮬레이션 담당 (KYNEX)", "sim@minaryhub.local", "dept_head", "mcp://kynex"},
			{7, 8, "ai_agent", "문서화 에이전트 (Kite-Writer)", "docs-bot@minaryhub.local", "worker", "mcp://kite-writer"},
		}
		for _, m := range members {
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO members (id, dept_id, kind, name, email, role, mcp_endpoint) VALUES (?, ?, ?, ?, ?, ?, ?)`,
				m.id, m.deptID, m.kind, m.name, m.email, m.role, m.mcp,
			); err != nil {
				return fmt.Errorf("seed member %s: %w", m.name, err)
			}
		}
		return nil
	})
}

func nowMillis() int64 {
	return time.Now().UnixMilli()
}

func anyInt64Ptr(v any) *int64 {
	if n, ok := v.(int64); ok {
		return &n
	}
	return nil
}

func anyString(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

// GetDepartmentByCode fetches a department by its short code (e.g. "DESIGN", "ELEC").
func (s *Store) GetDepartmentByCode(ctx context.Context, code string) (*Department, error) {
	var d Department
	var parentRaw, ownedRaw any
	var toolsJSON string
	err := s.db.QueryRowContext(ctx,
		`SELECT id, code, name, parent_id, owned_layer, tool_suite FROM departments WHERE code = ?`, code,
	).Scan(&d.ID, &d.Code, &d.Name, &parentRaw, &ownedRaw, &toolsJSON)
	if err != nil {
		return nil, fmt.Errorf("dept %s: %w", code, err)
	}
	d.ParentID = anyInt64Ptr(parentRaw)
	d.OwnedLayer = anyString(ownedRaw)
	_ = json.Unmarshal([]byte(toolsJSON), &d.ToolSuite)
	return &d, nil
}

// GetDefaultMemberForDept returns the first active member for a department code.
func (s *Store) GetDefaultMemberForDept(ctx context.Context, deptCode string) (*Member, error) {
	var m Member
	var active int
	err := s.db.QueryRowContext(ctx, `
		SELECT m.id, m.dept_id, d.code, m.kind, m.name, COALESCE(m.email, ''), m.role, m.mcp_endpoint, m.active
		  FROM members m
		  JOIN departments d ON d.id = m.dept_id
		 WHERE d.code = ? AND m.active = 1
		 ORDER BY m.id
		 LIMIT 1`, deptCode,
	).Scan(&m.ID, &m.DeptID, &m.DeptCode, &m.Kind, &m.Name, &m.Email, &m.Role, &m.MCPEndpoint, &active)
	if err != nil {
		return nil, fmt.Errorf("member for %s: %w", deptCode, err)
	}
	m.Active = active == 1
	return &m, nil
}

// ListDepartments returns all configured departments.
func (s *Store) ListDepartments(ctx context.Context) ([]Department, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, code, name, parent_id, owned_layer, tool_suite FROM departments ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Department
	for rows.Next() {
		var d Department
		var parentRaw, ownedRaw any
		var toolsJSON string
		if err := rows.Scan(&d.ID, &d.Code, &d.Name, &parentRaw, &ownedRaw, &toolsJSON); err != nil {
			return nil, err
		}
		d.ParentID = anyInt64Ptr(parentRaw)
		d.OwnedLayer = anyString(ownedRaw)
		_ = json.Unmarshal([]byte(toolsJSON), &d.ToolSuite)
		out = append(out, d)
	}
	return out, rows.Err()
}
