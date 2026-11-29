package store

import "github.com/knoxxr/bangdb"

// Migrations defines the versioned BangDB schema for KOrchestra Live Hub.
// It uses BangDB's B+Tree, USING memory, USING timeseries, CREATE CLOSURE,
// graph_walk/graph_path, JSON operators, and TRIGGERs in a single engine.
func Migrations() []bangdb.Migration {
	return []bangdb.Migration{
		{
			Version: 1,
			Name:    "org_and_projects",
			SQL: `
CREATE TABLE departments (
	id          INTEGER PRIMARY KEY,
	code        TEXT NOT NULL UNIQUE,
	name        TEXT NOT NULL,
	parent_id   INTEGER REFERENCES departments (id) ON DELETE SET NULL,
	owned_layer TEXT,
	tool_suite  TEXT NOT NULL DEFAULT '[]'
);
CREATE CLOSURE dept_tree ON departments (id, parent_id);

CREATE TABLE members (
	id           INTEGER PRIMARY KEY,
	dept_id      INTEGER NOT NULL REFERENCES departments (id),
	kind         TEXT NOT NULL CHECK (kind IN ('human', 'ai_agent')),
	name         TEXT NOT NULL,
	email        TEXT UNIQUE,
	role         TEXT NOT NULL CHECK (role IN ('pm', 'dept_head', 'engineer', 'reviewer', 'worker')),
	mcp_endpoint TEXT NOT NULL DEFAULT '',
	active       INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX idx_members_dept ON members (dept_id);

CREATE TABLE projects (
	id           INTEGER PRIMARY KEY,
	code         TEXT NOT NULL UNIQUE,
	name         TEXT NOT NULL,
	git_repo     TEXT NOT NULL DEFAULT '',
	status       TEXT NOT NULL CHECK (status IN ('planning', 'active', 'frozen', 'released', 'archived')) DEFAULT 'active',
	current_gate INTEGER NOT NULL DEFAULT 1,
	latest_seq   INTEGER NOT NULL DEFAULT 0,
	requirements TEXT NOT NULL DEFAULT '{}',
	created_at   INTEGER NOT NULL
);
`,
		},
		{
			Version: 2,
			Name:    "digital_twin_zero_copy_layers",
			SQL: `
CREATE TABLE twin_entities (
	uid          TEXT PRIMARY KEY,
	project_id   INTEGER NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
	kind         TEXT NOT NULL,
	display_name TEXT NOT NULL,
	status       TEXT NOT NULL CHECK (status IN ('active', 'orphaned', 'archived')) DEFAULT 'active',
	created_seq  INTEGER NOT NULL,
	updated_seq  INTEGER NOT NULL
);
CREATE INDEX idx_twin_entities_project ON twin_entities (project_id, status);

CREATE TABLE twin_layers (
	entity_uid    TEXT NOT NULL REFERENCES twin_entities (uid) ON DELETE CASCADE,
	layer         TEXT NOT NULL CHECK (layer IN ('mech', 'cae', 'elec', 'ctrl', 'sim', 'doc')),
	owner_dept_id INTEGER NOT NULL REFERENCES departments (id),
	rev           INTEGER NOT NULL DEFAULT 1,
	data          TEXT NOT NULL DEFAULT '{}',
	updated_by    INTEGER NOT NULL REFERENCES members (id),
	updated_seq   INTEGER NOT NULL,
	PRIMARY KEY (entity_uid, layer)
);
CREATE INDEX idx_twin_layers_layer ON twin_layers (layer);

CREATE TABLE twin_relations (
	src_uid  TEXT NOT NULL REFERENCES twin_entities (uid) ON DELETE CASCADE,
	rel_type TEXT NOT NULL,
	dst_uid  TEXT NOT NULL REFERENCES twin_entities (uid) ON DELETE CASCADE,
	layer    TEXT NOT NULL CHECK (layer IN ('mech', 'cae', 'elec', 'ctrl', 'sim', 'doc')),
	meta     TEXT NOT NULL DEFAULT '{}',
	PRIMARY KEY (src_uid, rel_type, dst_uid)
);
CREATE INDEX idx_twin_rel_src ON twin_relations (src_uid);
CREATE INDEX idx_twin_rel_dst ON twin_relations (dst_uid);

CREATE TABLE twin_checkpoints (
	id          INTEGER PRIMARY KEY,
	project_id  INTEGER NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
	name        TEXT NOT NULL,
	seq         INTEGER NOT NULL,
	note        TEXT NOT NULL DEFAULT '',
	created_by  INTEGER NOT NULL REFERENCES members (id),
	created_at  INTEGER NOT NULL,
	UNIQUE (project_id, name)
);

CREATE TABLE twin_patches_ts (
	ts         INTEGER NOT NULL,
	seq        INTEGER NOT NULL,
	project_id INTEGER NOT NULL,
	entity_uid TEXT NOT NULL,
	layer      TEXT NOT NULL,
	op         TEXT NOT NULL CHECK (op IN ('upsert', 'patch', 'orphan', 'rebind', 'relation', 'delete')),
	actor_id   INTEGER NOT NULL,
	patch_json TEXT NOT NULL
) USING timeseries WITH (time_column = ts, block_rows = 256);
`,
		},
		{
			Version: 3,
			Name:    "artifacts_workflow_gates_and_triggers",
			SQL: `
CREATE TABLE artifacts (
	id            INTEGER PRIMARY KEY,
	project_id    INTEGER NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
	owner_dept_id INTEGER NOT NULL REFERENCES departments (id),
	tool          TEXT NOT NULL,
	kind          TEXT NOT NULL,
	logical_key   TEXT NOT NULL,
	latest_rev    INTEGER NOT NULL DEFAULT 0,
	is_stale      INTEGER NOT NULL DEFAULT 0,
	meta          TEXT NOT NULL DEFAULT '{}',
	UNIQUE (project_id, logical_key)
);

CREATE TABLE artifact_releases (
	id           INTEGER PRIMARY KEY,
	artifact_id  INTEGER NOT NULL REFERENCES artifacts (id) ON DELETE CASCADE,
	rev          INTEGER NOT NULL,
	tag          TEXT NOT NULL,
	git_commit   TEXT NOT NULL DEFAULT '',
	content_hash TEXT NOT NULL,
	published_by INTEGER NOT NULL REFERENCES members (id),
	metrics      TEXT NOT NULL DEFAULT '{}',
	status       TEXT NOT NULL CHECK (status IN ('published', 'superseded', 'rejected')) DEFAULT 'published',
	published_at INTEGER NOT NULL,
	UNIQUE (artifact_id, rev)
);

CREATE TABLE artifact_deps (
	downstream_id INTEGER NOT NULL REFERENCES artifacts (id) ON DELETE CASCADE,
	upstream_id   INTEGER NOT NULL REFERENCES artifacts (id) ON DELETE CASCADE,
	pinned_rev    INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (downstream_id, upstream_id)
);
CREATE CLOSURE artifact_dag ON artifact_deps (downstream_id, upstream_id);

CREATE TABLE change_requests (
	id              INTEGER PRIMARY KEY,
	project_id      INTEGER NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
	kind            TEXT NOT NULL CHECK (kind IN ('ECO', 'NCR', 'IO_CHANGE')),
	severity        TEXT NOT NULL CHECK (severity IN ('blocker', 'major', 'minor')),
	from_dept_id    INTEGER NOT NULL REFERENCES departments (id),
	to_dept_id      INTEGER NOT NULL REFERENCES departments (id),
	target_entity   TEXT REFERENCES twin_entities (uid) ON DELETE SET NULL,
	title           TEXT NOT NULL,
	payload         TEXT NOT NULL DEFAULT '{}',
	status          TEXT NOT NULL CHECK (status IN ('open', 'in_review', 'resolved', 'verified', 'closed')) DEFAULT 'open',
	created_by      INTEGER NOT NULL REFERENCES members (id),
	created_at      INTEGER NOT NULL
);
CREATE INDEX idx_cr_project_status ON change_requests (project_id, status);

CREATE TABLE stage_gates (
	id          INTEGER PRIMARY KEY,
	project_id  INTEGER NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
	gate_no     INTEGER NOT NULL CHECK (gate_no BETWEEN 1 AND 4),
	status      TEXT NOT NULL CHECK (status IN ('locked', 'ready', 'approved', 'rejected')) DEFAULT 'locked',
	approved_by INTEGER REFERENCES members (id),
	approved_at INTEGER,
	summary     TEXT NOT NULL DEFAULT '{}',
	UNIQUE (project_id, gate_no)
);

CREATE TRIGGER trg_release_mark_stale
AFTER INSERT ON artifact_releases
WHEN NEW.status = 'published'
BEGIN
	UPDATE artifacts
	   SET latest_rev = NEW.rev, is_stale = 0
	 WHERE id = NEW.artifact_id;

	UPDATE artifacts
	   SET is_stale = 1
	 WHERE id IN (
		SELECT des FROM artifact_dag
		 WHERE anc = NEW.artifact_id AND depth > 0
	 );
END;

CREATE TRIGGER trg_gate_block_open_ncr
BEFORE UPDATE OF status ON stage_gates
WHEN NEW.status = 'approved'
BEGIN
	SELECT RAISE(ABORT, 'open blocker NCR/ECO prevents gate approval')
	 WHERE EXISTS (
		SELECT 1 FROM change_requests
		 WHERE project_id = NEW.project_id
		   AND severity = 'blocker'
		   AND status NOT IN ('verified', 'closed')
	 );

	SELECT RAISE(ABORT, 'stale artifacts prevent gate approval')
	 WHERE EXISTS (
		SELECT 1 FROM artifacts
		 WHERE project_id = NEW.project_id
		   AND is_stale = 1
	 );
END;
`,
		},
		{
			Version: 4,
			Name:    "runtime_memory_and_telemetry_timeseries",
			SQL: `
CREATE TABLE agent_presence (
	agent_id     TEXT PRIMARY KEY,
	member_id    INTEGER NOT NULL REFERENCES members (id) ON DELETE CASCADE,
	hostname     TEXT NOT NULL,
	tools_ready  TEXT NOT NULL DEFAULT '[]',
	status       TEXT NOT NULL CHECK (status IN ('online', 'busy', 'offline')),
	last_seen_ts INTEGER NOT NULL
) USING memory;

CREATE TABLE active_sim_sessions (
	session_id TEXT PRIMARY KEY,
	project_id INTEGER NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
	started_by INTEGER NOT NULL REFERENCES members (id),
	topology   TEXT NOT NULL DEFAULT '{}',
	started_at INTEGER NOT NULL
) USING memory;

CREATE TABLE artifact_locks (
	entity_uid  TEXT PRIMARY KEY REFERENCES twin_entities (uid) ON DELETE CASCADE,
	layer       TEXT NOT NULL,
	holder_id   INTEGER NOT NULL REFERENCES members (id) ON DELETE CASCADE,
	acquired_at INTEGER NOT NULL
) USING memory;

CREATE TABLE sim_kpi_ts (
	ts         INTEGER NOT NULL,
	project_id INTEGER NOT NULL,
	session_id TEXT NOT NULL,
	metric     TEXT NOT NULL,
	val        REAL NOT NULL
) USING timeseries WITH (time_column = ts, block_rows = 256);

CREATE TABLE plc_signal_ts (
	ts         INTEGER NOT NULL,
	project_id INTEGER NOT NULL,
	session_id TEXT NOT NULL,
	tag_name   TEXT NOT NULL,
	val        REAL NOT NULL
) USING timeseries WITH (time_column = ts, block_rows = 1024);

CREATE TABLE job_events_ts (
	ts          INTEGER NOT NULL,
	project_id  INTEGER NOT NULL,
	dept_id     INTEGER NOT NULL,
	actor_id    INTEGER NOT NULL,
	event_type  TEXT NOT NULL,
	ok          INTEGER NOT NULL,
	duration_ms INTEGER NOT NULL,
	detail      TEXT NOT NULL DEFAULT '{}'
) USING timeseries WITH (time_column = ts, block_rows = 256);
`,
		},
	}
}
