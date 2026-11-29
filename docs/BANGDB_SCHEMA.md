# BangDB 기반 부서형 프로젝트 오케스트레이터 DB 아키텍처

`MinaryHub/BangDB` 저장소의 실제 구현 기능을 확인한 결과, 일반적으로 **PostgreSQL(관계형) + Redis(인메모리 상태) + Neo4j(그래프/의존성) + InfluxDB(시계열)** 4개의 DB를 조합해야 구현할 수 있는 엔지니어링 오케스트레이션 요구사항을 **순수 Go 기반 `BangDB` 단일 엔진**으로 모두 수용할 수 있습니다.

---

## 1. BangDB 기능 ↔ 오케스트레이터 요구사항 1:1 매핑

| 오케스트레이터 요구사항 | 기존 일반 아키텍처 | **BangDB 네이티브 활용 방식** |
|---|---|---|
| 부서·계정·프로젝트·핸드오프·ECO·결재 | PostgreSQL | **기본 B+Tree 테이블** + `FOREIGN KEY` / `CHECK` / `db.Migrate` |
| 조직도 계층 · BOM 계층 · **산출물 의존성 DAG** | 별도 재귀 로직 / Neo4j | **`CREATE CLOSURE`** (자동 전이 폐포, 순환 원천 차단, 하위 조회 ~1 ms) |
| 요구사항 추적(RTM) · 설계변경 영향 경로 분석 | Neo4j / Graph DB | **`graph_walk` · `graph_path`** (임의 방향 탐색 · 최단 경로 추적) |
| 부서 PC(`KAgent`) 접속상태 · 편집 락 · 가상시운전 세션 | Redis | **`USING memory`** 인메모리 테이블 (B+Tree 부모 테이블과 `FK CASCADE` 연동) |
| 가상 시운전 I/O 파형 · KYNEX KPI 추이 · 실행 로그 | InfluxDB / TimescaleDB | **`USING timeseries`** + `time_bucket()` 집계 |
| Stage-Gate 강제 차단 · 변경 시 자동 Stale 전파 | 앱 코드 분산 처리 | **`CREATE TRIGGER`** + `RAISE(ABORT, ...)` DB 레벨 이중 보장 |
| 도구별 가변 메타데이터(응력·UPH·문서번호 등) | 별도 문서 DB | **JSON 컬럼** (`->`, `->>`) + 식 인덱스 |
| DB 운영·점검 UI & 타 언어(Python/Rust/TS) 연동 | Adminer + 별도 API | **`httpapi.New`** + **`BangDB.Manager`** 즉시 연결, Go 클라이언트는 `44 µs` TCP/TLS |
| 무중단 백업 · 보안 · 고가용성(HA) | 외부 인프라 구축 | **`db.Backup`** · **AES-256-XTS 암호화** · **`replication`** (Primary→Replica + `Promote`) |

---

## 2. BangDB 중심 서버·부서 토폴로지

```mermaid
flowchart TD
    subgraph SERVER["KOrchestra Server (Go 단일 바이너리)"]
        API["REST / SSE / MCP Hub API"]
        ENGINE["부서 워크플로우 · ECO · Gate 엔진"]
        BDB["BangDB Embedded Primary (AES-256-XTS)"]
        HAPI["BangDB HTTP API (httpapi.New)"]
        REPL["Replication Primary (:7070)"]

        API <--> ENGINE
        ENGINE <--> BDB
        BDB <--> HAPI
        BDB --> REPL
    end

    subgraph OPS["운영 · 백업 · 분석"]
        MGR["BangDB.Manager (관리자 SQL/테이블 콘솔)"]
        REP["BangDB Replica (읽기 전용 대시보드 · 장애 승격)"]
        BAK["온라인 백업 (db.Backup / PITR)"]
    end

    subgraph DEPTS["부서별 워크스테이션 & AI 워커 (KAgent)"]
        D1["설계 부서 (Kreate)"]
        D2["구조해석 부서 (KStruct / AI 워커)"]
        D3["시뮬레이션 부서 (KYNEX)"]
        D4["프로그래밍 부서 (FactoryBuilder · vPLC)"]
        D5["문서화 부서 (Kite-Writer / AI 워커)"]
    end

    HAPI <--> MGR
    REPL -- "실시간 WAL 미러링" --> REP
    BDB --> BAK

    D1 & D2 & D3 & D4 & D5 <--> API
```

- **Go 오케스트레이터 서버(`KOrchestra`)**가 `BangDB`를 **임베디드 모드(`bangdb.OpenWithOptions`)**로 직접 열어 네트워크 오버헤드 없이 초고속 트랜잭션을 처리합니다.
- 동시에 내부적으로 `httpapi.New`를 관리자 포트에 붙여 두면, 별도 어드민 툴을 새로 만들지 않아도 이미 개발하신 **`BangDB.Manager`**로 프로젝트/부서/시계열 데이터를 즉시 조회·디버깅할 수 있습니다.
- Python(`KStruct`), Rust(`Kreate`, `KYNEX`, `NexPLC`), TypeScript(`Kite-Writer`)에서 직접 DB에 붙기보다 `KOrchestra` API를 거치게 하되, 대량 시계열 수집(가상 시운전 파형 등)은 BangDB TCP/HTTP 배치 엔드포인트(`/batch`)로 고속 적재할 수 있습니다.

---

## 3. BangDB 핵심 스키마 설계 (실제 BangDB SQL 문법 기준)

`db.Migrate(ctx, []bangdb.Migration{...})`로 버전 관리하는 것을 기준으로 설계했습니다.

### 3.1 조직 · 부서 · 멤버 (사람 + AI 워커 통합) & 조직 계층 폐포

```sql
-- 1. 부서 정의 (계층형 조직 지원)
CREATE TABLE departments (
    id          INTEGER PRIMARY KEY,
    code        TEXT NOT NULL UNIQUE,   -- 'PM', 'DESIGN', 'CAE', 'SIM', 'PROG', 'DOCS', 'ELEC', 'QA'
    name        TEXT NOT NULL,
    parent_id   INTEGER REFERENCES departments (id) ON DELETE SET NULL,
    tool_suite  TEXT NOT NULL DEFAULT '[]' -- JSON 배열: ["Kreate"], ["KYNEX","RobotEmulator"] 등
);

-- 부서 계층 자동 폐포: 상위 부서장이 하위 부서 전체를 1ms 내 조회, 순환 방지
CREATE CLOSURE dept_tree ON departments (id, parent_id);

-- 2. 부서원 (사람과 AI 에이전트 워커를 동일 엔티티로 추상화)
CREATE TABLE members (
    id          INTEGER PRIMARY KEY,
    dept_id     INTEGER NOT NULL REFERENCES departments (id),
    kind        TEXT NOT NULL CHECK (kind IN ('human', 'ai_agent')),
    name        TEXT NOT NULL,
    email       TEXT UNIQUE,
    role        TEXT NOT NULL CHECK (role IN ('pm', 'dept_head', 'engineer', 'reviewer', 'worker')),
    mcp_endpoint TEXT,                  -- ai_agent인 경우 연결할 MCP/워커 주소
    active      INTEGER NOT NULL DEFAULT 1
);

-- 3. 프로젝트 & 부서별 참여 매핑
CREATE TABLE projects (
    id          INTEGER PRIMARY KEY,
    code        TEXT NOT NULL UNIQUE,   -- 예: 'PRJ-2026-CELL01'
    name        TEXT NOT NULL,
    git_repo    TEXT NOT NULL,
    status      TEXT NOT NULL CHECK (status IN ('planning', 'active', 'frozen', 'released', 'archived')),
    current_gate INTEGER NOT NULL DEFAULT 1,
    requirements TEXT NOT NULL DEFAULT '{}', -- JSON: {"min_sf": 2.0, "target_uph": 120, "max_collisions": 0}
    created_at  INTEGER NOT NULL
);
```

### 3.2 산출물(Artifact) · 릴리스 핀닝 · 디지털 스레드 DAG (`CREATE CLOSURE`)

```sql
-- 4. 부서 소유 산출물 등록부
CREATE TABLE artifacts (
    id              INTEGER PRIMARY KEY,
    project_id      INTEGER NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
    owner_dept_id   INTEGER NOT NULL REFERENCES departments (id),
    tool            TEXT NOT NULL CHECK (tool IN ('kreate','kstruct','kynex','vplc','factorybuilder','kite-writer','robot-emulator','ezboard')),
    kind            TEXT NOT NULL,      -- 'cad_assembly', 'fea_study', 'sim_cell', 'plc_program', 'fsm_logic', 'doc_report', 'io_contract'
    logical_key     TEXT NOT NULL,      -- 예: 'cad/arm_bracket.kreate'
    latest_rev      INTEGER NOT NULL DEFAULT 0,
    is_stale        INTEGER NOT NULL DEFAULT 0, -- 상위 변경으로 재검증 필요 시 1
    meta            TEXT NOT NULL DEFAULT '{}', -- JSON: 안전율, UPH, 충돌수, 문서번호 등
    UNIQUE (project_id, logical_key)
);

-- 5. 불변 릴리스 스냅샷 (부서 간 인계의 단위 - Snapshot Pinning)
CREATE TABLE artifact_releases (
    id              INTEGER PRIMARY KEY,
    artifact_id     INTEGER NOT NULL REFERENCES artifacts (id) ON DELETE CASCADE,
    rev             INTEGER NOT NULL,
    tag             TEXT NOT NULL,      -- 예: 'CAD-v1.2', 'SIM-v0.8'
    git_commit      TEXT NOT NULL,
    content_hash    TEXT NOT NULL,
    published_by    INTEGER NOT NULL REFERENCES members (id),
    metrics         TEXT NOT NULL DEFAULT '{}', -- JSON: {"safety_factor": 2.31, "uph": 126}
    status          TEXT NOT NULL CHECK (status IN ('published', 'superseded', 'rejected')),
    published_at    INTEGER NOT NULL,
    UNIQUE (artifact_id, rev)
);

-- 6. 산출물 의존성 간선 (downstream이 upstream에 의존)
CREATE TABLE artifact_deps (
    downstream_id   INTEGER NOT NULL REFERENCES artifacts (id) ON DELETE CASCADE,
    upstream_id     INTEGER NOT NULL REFERENCES artifacts (id) ON DELETE CASCADE,
    pinned_rev      INTEGER,            -- 현재 수신 부서가 고정(Pin)해 사용 중인 상위 리비전
    PRIMARY KEY (downstream_id, upstream_id)
);

-- ★ 디지털 스레드 DAG 자동 폐포: 순환 의존성 DB 레벨 차단 + 변경 영향권 즉시 전파
CREATE CLOSURE artifact_dag ON artifact_deps (downstream_id, upstream_id);

-- 7. BOM 계층 (부품-조립품 구조)
CREATE TABLE bom_parts (
    id          INTEGER PRIMARY KEY,
    project_id  INTEGER NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
    part_no     TEXT NOT NULL,
    name        TEXT NOT NULL,
    material_id TEXT,                   -- KStruct 22종 규격 코드와 일치 ('s235', 'sus304' 등)
    cad_node_id TEXT,                   -- Kreate 씬 노드 ID
    props       TEXT NOT NULL DEFAULT '{}',
    UNIQUE (project_id, part_no)
);

CREATE TABLE bom_edges (
    child_id    INTEGER NOT NULL REFERENCES bom_parts (id) ON DELETE CASCADE,
    parent_id   INTEGER REFERENCES bom_parts (id) ON DELETE CASCADE,
    qty         INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (child_id, parent_id)
);

CREATE CLOSURE bom_tree ON bom_edges (child_id, parent_id);
```

### 3.3 부서 간 핸드오프 · ECO/NCR · 공동 계약 승인 · Stage-Gate

```sql
-- 8. 부서 간 핸드오프 작업함 (Inbox)
CREATE TABLE handoffs (
    id              INTEGER PRIMARY KEY,
    project_id      INTEGER NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
    release_id      INTEGER NOT NULL REFERENCES artifact_releases (id),
    from_dept_id    INTEGER NOT NULL REFERENCES departments (id),
    to_dept_id      INTEGER NOT NULL REFERENCES departments (id),
    assigned_to     INTEGER REFERENCES members (id), -- 사람 또는 AI 워커
    state           TEXT NOT NULL CHECK (state IN ('pending', 'adopted', 'in_progress', 'completed', 'rejected')),
    note            TEXT,
    created_at      INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL
);

-- 9. 역방향 수정 요청 (ECO / NCR 티켓)
CREATE TABLE change_requests (
    id              INTEGER PRIMARY KEY,
    project_id      INTEGER NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
    kind            TEXT NOT NULL CHECK (kind IN ('ECO', 'NCR', 'IO_CHANGE')),
    severity        TEXT NOT NULL CHECK (severity IN ('blocker', 'major', 'minor')),
    from_dept_id    INTEGER NOT NULL REFERENCES departments (id),
    to_dept_id      INTEGER NOT NULL REFERENCES departments (id),
    target_artifact INTEGER REFERENCES artifacts (id),
    title           TEXT NOT NULL,
    payload         TEXT NOT NULL DEFAULT '{}', -- JSON: 3D 문제 좌표, 응력 컬러맵 경로, 충돌 쌍 등
    status          TEXT NOT NULL CHECK (status IN ('open', 'in_review', 'resolved', 'verified', 'closed')),
    created_by      INTEGER NOT NULL REFERENCES members (id),
    created_at      INTEGER NOT NULL
);

-- 10. 부서 경계 계약(io-contract 등) 공동 승인 (Dual Sign-off)
CREATE TABLE contract_approvals (
    release_id      INTEGER NOT NULL REFERENCES artifact_releases (id) ON DELETE CASCADE,
    dept_id         INTEGER NOT NULL REFERENCES departments (id),
    approver_id     INTEGER REFERENCES members (id),
    decision        TEXT NOT NULL CHECK (decision IN ('pending', 'approved', 'rejected')),
    decided_at      INTEGER,
    PRIMARY KEY (release_id, dept_id)
);

-- 11. Stage-Gate 승인 테이블
CREATE TABLE stage_gates (
    id              INTEGER PRIMARY KEY,
    project_id      INTEGER NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
    gate_no         INTEGER NOT NULL CHECK (gate_no BETWEEN 1 AND 4),
    status          TEXT NOT NULL CHECK (status IN ('locked', 'ready', 'approved', 'rejected')),
    approved_by     INTEGER REFERENCES members (id),
    approved_at     INTEGER,
    summary         TEXT NOT NULL DEFAULT '{}',
    UNIQUE (project_id, gate_no)
);

-- 12. 요구사항 추적성 그래프 링크 (graph_walk / graph_path 대상)
CREATE TABLE trace_links (
    src_uri         TEXT NOT NULL,      -- 예: 'req:UPH-01', 'part:BRK-001', 'art:42', 'io:CONV_START'
    rel             TEXT NOT NULL,      -- 'verified_by', 'implements', 'documented_in', 'wired_to'
    dst_uri         TEXT NOT NULL,
    PRIMARY KEY (src_uri, rel, dst_uri)
);
CREATE INDEX idx_trace_src ON trace_links (src_uri);
CREATE INDEX idx_trace_dst ON trace_links (dst_uri);
```

### 3.4 DB 레벨 자동화 트리거 (Stale 자동 전파 & Gate 차단)

```sql
-- 트리거 A: 상위 산출물의 새 릴리스가 발행되면, artifact_dag의 모든 하위 산출물을 자동으로 is_stale = 1 마킹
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

-- 트리거 B: 프로젝트에 미해결 blocker NCR/ECO가 남아 있으면 Stage-Gate 승인 원천 차단
CREATE TRIGGER trg_gate_block_open_ncr
BEFORE UPDATE OF status ON stage_gates
WHEN NEW.status = 'approved'
BEGIN
    SELECT RAISE(ABORT, '미해결 blocker NCR/ECO가 존재하여 Gate를 승인할 수 없습니다')
     WHERE EXISTS (
         SELECT 1 FROM change_requests
          WHERE project_id = NEW.project_id
            AND severity = 'blocker'
            AND status NOT IN ('verified', 'closed')
     );

    SELECT RAISE(ABORT, '재검증이 필요한(Stale) 산출물이 남아 있어 Gate를 승인할 수 없습니다')
     WHERE EXISTS (
         SELECT 1 FROM artifacts
          WHERE project_id = NEW.project_id
            AND is_stale = 1
     );
END;
```

### 3.5 실시간 런타임 상태 (`USING memory`) — Redis 대체

```sql
-- 13. 부서 PC KAgent 및 AI 워커 실시간 접속 상태 (Heartbeat)
CREATE TABLE agent_presence (
    agent_id        TEXT PRIMARY KEY,
    member_id       INTEGER NOT NULL REFERENCES members (id) ON DELETE CASCADE,
    hostname        TEXT NOT NULL,
    tools_ready     TEXT NOT NULL DEFAULT '[]', -- JSON: 설치·실행 가능한 로컬 도구 버전
    status          TEXT NOT NULL CHECK (status IN ('online', 'busy', 'offline')),
    last_seen_ts    INTEGER NOT NULL
) USING memory;

-- 14. 실행 중인 가상 시운전 세션 & 포트 점유 현황
CREATE TABLE active_sim_sessions (
    session_id      TEXT PRIMARY KEY,
    project_id      INTEGER NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
    started_by      INTEGER NOT NULL REFERENCES members (id),
    topology        TEXT NOT NULL,      -- JSON: {"kreate_relay":7878,"kynex":8090,"vplc_modbus":1502}
    started_at      INTEGER NOT NULL
) USING memory;

-- 15. 산출물 편집 락 (동시 수정 충돌 방지)
CREATE TABLE artifact_locks (
    artifact_id     INTEGER PRIMARY KEY REFERENCES artifacts (id) ON DELETE CASCADE,
    holder_id       INTEGER NOT NULL REFERENCES members (id) ON DELETE CASCADE,
    acquired_at     INTEGER NOT NULL
) USING memory;
```

### 3.6 시계열 텔레메트리 (`USING timeseries`) — InfluxDB 대체

```sql
-- 16. 가상 시운전 중 KYNEX KPI 시계열 (UPH, 사이클타임, 충돌, 가동률)
CREATE TABLE sim_kpi_ts (
    ts              INTEGER NOT NULL,   -- Unix ms
    project_id      INTEGER NOT NULL,
    session_id      TEXT NOT NULL,
    metric          TEXT NOT NULL,      -- 'uph', 'cycle_time_ms', 'utilization', 'collision_count'
    val             REAL NOT NULL
) USING timeseries WITH (time_column = ts, block_rows = 256);

-- 17. vPLC / FactoryBuilder 가상 시운전 I/O 시그널 파형 로그 (KScope 연동)
CREATE TABLE plc_signal_ts (
    ts              INTEGER NOT NULL,   -- Unix ms
    project_id      INTEGER NOT NULL,
    session_id      TEXT NOT NULL,
    tag_name        TEXT NOT NULL,      -- io-contract.yaml의 태그명
    val             REAL NOT NULL
) USING timeseries WITH (time_column = ts, block_rows = 1024);

-- 18. 부서별 배치/검증/에이전트 실행 감사 시계열
CREATE TABLE job_events_ts (
    ts              INTEGER NOT NULL,
    project_id      INTEGER NOT NULL,
    dept_id         INTEGER NOT NULL,
    actor_id        INTEGER NOT NULL,
    event_type      TEXT NOT NULL,      -- 'fea_solve', 'sim_run', 'sil_test', 'doc_build', 'gate_approve'
    ok              INTEGER NOT NULL,
    duration_ms     INTEGER NOT NULL,
    detail          TEXT
) USING timeseries WITH (time_column = ts, block_rows = 256);
```

---

## 4. BangDB 강점이 드러나는 핵심 오케스트레이션 쿼리 4종

1. **설계부서가 CAD를 수정했을 때 영향받는 타 부서 산출물 즉시 조회 (`artifact_dag`)**
   ```sql
   SELECT d.name AS affected_dept, a.tool, a.logical_key, g.depth
     FROM artifact_dag g
     JOIN artifacts a   ON a.id = g.des
     JOIN departments d ON d.id = a.owner_dept_id
    WHERE g.anc = :cad_artifact_id AND g.depth > 0
    ORDER BY g.depth, d.id;
   ```

2. **요구사항(`req:SF-01`)에서 최종 문서(`doc:FAT-RPT`)까지 추적 경로 검증 (`graph_path`)**
   ```sql
   SELECT step, node
     FROM graph_path('trace_links', 'src_uri', 'dst_uri', 'req:SF-01', 'doc:FAT-RPT')
    ORDER BY step;
   ```

3. **가상 시운전 1시간 실행 결과의 5분 단위 UPH 추이 집계 (`time_bucket`)**
   ```sql
   SELECT time_bucket(300000, ts) AS bucket_ms,
          round(avg(val), 1) AS avg_uph,
          min(val) AS min_uph
     FROM sim_kpi_ts
    WHERE project_id = :prj_id AND session_id = :sess_id AND metric = 'uph'
    GROUP BY bucket_ms
    ORDER BY bucket_ms;
   ```

4. **상위 부서장 관할 하위 부서 전체의 미해결 ECO/NCR 한눈에 조회 (`dept_tree`)**
   ```sql
   SELECT d.name AS dept, c.kind, c.severity, c.title, c.status
     FROM change_requests c
     JOIN dept_tree t   ON t.des = c.to_dept_id
     JOIN departments d ON d.id = c.to_dept_id
    WHERE t.anc = :head_dept_id
      AND c.status NOT IN ('verified', 'closed')
    ORDER BY c.severity, c.created_at;
   ```

---

## 5. 운영·보안·확장 설계 포인트

- **무중단 백업 & PITR**: 오케스트레이터 서버에 내장 스케줄러를 두어 매일 `db.Backup("backups/korchestra-YYYYMMDD.db")`를 수행하고, 설계 데이터 보호를 위해 `EncryptionKey`(AES-256-XTS)를 OS 키체인/환경 변수에서 주입합니다.
- **읽기 부하 분리**: 대시보드·리포팅·`BangDB.Manager` 조회가 많아지면 `replication.NewPrimary` / `StartReplica`로 읽기 전용 레플리카를 띄워 가상 시운전 시계열 쓰기 성능을 그대로 유지합니다.
- **대용량 바이너리 분리 원칙**: `.kreate`, STEP, `.kst`, `.hwpx`, 시뮬레이션 영상 등 **대용량 파일 본체는 Git(LFS) 또는 프로젝트 스토리지**에 두고, `BangDB`에는 **경로·Git 커밋·SHA-256 해시·추출된 수치/JSON·관계/시계열**만 저장해야 DB 크기가 가볍게 유지되고 백업/복제가 초단위로 끝납니다.
