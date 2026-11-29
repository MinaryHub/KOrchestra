# 파일 복사 없는 실시간 다학제 공동작업(Seamless Co-Authoring) 아키텍처

> [!IMPORTANT]
> **패러다임 전환: 파일 중심(File-Copy PDM) → 엔티티·레이어 중심(Live Unified Digital Twin)**
> 과거 방식에서 전장·제어·시뮬레이션 부서가 설계 파일을 복사해 수정해야 했던 근본 원인은 **형상(3D)·배선(전장)·태그(제어)·물리(시뮬)·설명(문서)이 하나의 파일 안에 묶여 있었기 때문**입니다.
> 이를 해결하기 위해 **OpenUSD의 레이어링(Layering)**과 **게임 엔진의 ECS(Entity-Component-System)** 구조를 `BangDB` + `kreate-relay` + `MCP` 위에 구현합니다.

---

## 1. 핵심 개념: 하나의 엔티티, 부서별 레이어 (Zero-Copy Overlay)

프로젝트의 모든 설비·부품·센서·로봇은 `BangDB`에 **단 하나의 불변 UUID(`entity_uid`)**로 존재합니다.
각 부서는 타 부서의 파일을 복사하지 않고, **공유 엔티티 위에 자기 부서 전용 레이어(Layer)만 덧붙여 쓰기(Write)**하며 타 부서 레이어는 **실시간 읽기(Subscribe)**합니다.

```mermaid
flowchart TD
    subgraph TWIN["BangDB 단일 통합 모델 (Unified Digital Twin)"]
        ENT["공유 엔티티: ent:cyl_stopper_01\n(불변 UUID · 프로젝트 전체 유일)"]
        L_MECH["layer:mech (기구)\n3D 형상 · 좌표 · 스트로크 80mm · 재질"]
        L_CAE["layer:cae (해석)\n안전율 2.4 · 최대응력 · 구속면"]
        L_ELEC["layer:elec (전장)\n밸브 SOL_Y01 · 센서 LS_X01/X02 · 단자 TB1-12"]
        L_CTRL["layer:ctrl (제어)\n태그 CYL01_FWD · Modbus 주소 · FSM 상태"]
        L_SIM["layer:sim (시뮬)\n속도 · 충돌볼륨 · vPLC I/O 바인딩"]
        L_DOC["layer:doc (문서)\n품명 · 점검주기 · 누름틀 바인딩"]

        ENT --- L_MECH
        ENT --- L_CAE
        ENT --- L_ELEC
        ENT --- L_CTRL
        ENT --- L_SIM
        ENT --- L_DOC
    end

    KR["설계 부서 (Kreate)"] -- "Write: mech" --> L_MECH
    KS["해석 부서 (KStruct)"] -- "Write: cae" --> L_CAE
    KE["전장 부서 (KElec / ezBoard)"] -- "Write: elec" --> L_ELEC
    PR["프로그래밍 부서 (FactoryBuilder / vPLC)"] -- "Write: ctrl" --> L_CTRL
    KX["시뮬레이션 부서 (KYNEX)"] -- "Write: sim" --> L_SIM
    KW["문서화 부서 (Kite-Writer)"] -- "Write: doc" --> L_DOC

    L_MECH -. "실시간 구독 (복사 없음)" .-> KE & KS & KX & KW
    L_ELEC -. "실시간 구독 (복사 없음)" .-> PR & KX & KW
    L_CTRL -. "실시간 구독 (복사 없음)" .-> KX & KW
```

- **부서 간 쓰기 충돌 제로**: 설계 부서는 `layer:mech`만, 전장 부서는 `layer:elec`만, 제어 부서는 `layer:ctrl`만 수정합니다. 같은 실린더를 네 부서가 동시에 열어 작업해도 파일 충돌이 발생하지 않습니다.
- **이미 구축된 강점의 확장**: 이미 `Kreate → KYNEX` 사이에 성공적으로 구현된 **`kreate-relay` 실시간 패치 스트리밍** 개념을, 3D 형상뿐 아니라 **전장·제어·해석·문서 메타데이터 전체(`KOrchestra Live Sync Bus`)**로 확장하는 구조입니다.

---

## 2. 설계 변경 시 전 부서 실시간 연동 시나리오 (Zero-Copy Flow)

기구 설계자가 `Kreate`에서 **스토퍼 실린더 위치를 X +150mm 옮기고, 스트로크를 50mm → 80mm로 바꾸며, 실린더 1개를 추가**했을 때 각 부서에서 벌어지는 흐름입니다.

```mermaid
sequenceDiagram
    participant KR as 설계 (Kreate)
    participant BUS as KOrchestra Live Bus + BangDB
    participant KE as 전장 (KElec / ezBoard)
    participant PR as 프로그래밍 (FactoryBuilder / vPLC)
    participant KX as 시뮬레이션 (KYNEX)
    participant KW as 문서화 (Kite-Writer)

    KR->>BUS: layer:mech 패치 (cyl_01 이동/스트로크 80mm, cyl_02 신규 생성)
    par 전 부서 실시간 Push (복사/Export 없음)
        BUS-->>KE: 알림: cyl_01 케이블 길이 자동 재계산 / 미배선 장치 cyl_02 감지
        BUS-->>KX: kreate-relay(3D) + cyl_01 스트로크 80mm 즉시 반영
        BUS-->>KW: 문서 바인딩 필드 2건 최신화 대기 표시
    end

    KE->>KE: cyl_02 클릭 -> PLC 출력 Y05, 센서 X10/X11 단자 배선
    KE->>BUS: layer:elec 패치 (cyl_02 결선·단자대 완료)

    BUS-->>PR: cyl_02 전장 I/O 자동 생성 알림 (CYL02_CMD, CYL02_LS_FWD/BWD)
    BUS-->>KX: cyl_02 I/O 시그널 테이블 자동 반영

    PR->>PR: 자동 생성된 태그로 FactoryBuilder FSM 시퀀스 추가 -> vPLC 배포
    PR->>BUS: layer:ctrl 패치 (FSM 및 vPLC 주소 확정)

    BUS-->>KX: vPLC 주소 자동 바인딩 완료
    KX<<->>PR: 즉시 통합 가상 시운전 실행 (수동 I/O 매핑 0건)
    KX->>BUS: layer:sim 결과 (UPH 128, 충돌 0건)

    BUS-->>KW: BOM · I/O 리스트 · FSM 도표 · UPH 표 자동 바인딩 갱신
    KW->>KW: 변경 추적(Track Changes)으로 변경분만 검토 후 수락
```

---

## 3. `BangDB` 실시간 공동작업 테이블 확장 설계

기존 [BANGDB_SCHEMA.md](BANGDB_SCHEMA.md)의 스키마에 아래 **4개 테이블(Entity · Layer · Relation · Patch Stream)**을 추가하면 파일 복사 없는 라이브 공동작업 엔진이 완성됩니다.

```sql
-- 1. 공유 디지털 트윈 엔티티 (프로젝트 전체에서 불변 UUID 유지)
CREATE TABLE twin_entities (
    uid             TEXT PRIMARY KEY,       -- 예: 'ent:cyl_stopper_01' (UUIDv7)
    project_id      INTEGER NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
    kind            TEXT NOT NULL,          -- 'robot', 'cylinder', 'sensor', 'conveyor', 'valve', 'bracket', 'panel'
    display_name    TEXT NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('active', 'orphaned', 'archived')) DEFAULT 'active',
    created_seq     INTEGER NOT NULL,
    updated_seq     INTEGER NOT NULL
);

-- 2. 부서별 오버레이 레이어 (부서당 1행, 서로 덮어쓰지 않음)
CREATE TABLE twin_layers (
    entity_uid      TEXT NOT NULL REFERENCES twin_entities (uid) ON DELETE CASCADE,
    layer           TEXT NOT NULL CHECK (layer IN ('mech', 'cae', 'elec', 'ctrl', 'sim', 'doc')),
    owner_dept_id   INTEGER NOT NULL REFERENCES departments (id),
    rev             INTEGER NOT NULL DEFAULT 1,
    data            TEXT NOT NULL,          -- JSON: 각 부서 고유 속성
    updated_by      INTEGER NOT NULL REFERENCES members (id),
    updated_seq     INTEGER NOT NULL,
    PRIMARY KEY (entity_uid, layer)
);

-- 3. 다학제 관계 그래프 (기구 조립 · 전장 결선 · 공압 · 제어 구동 연결)
CREATE TABLE twin_relations (
    src_uid         TEXT NOT NULL REFERENCES twin_entities (uid) ON DELETE CASCADE,
    rel_type        TEXT NOT NULL,          -- 'mounted_on', 'wired_to', 'powered_by', 'plumbed_to', 'driven_by', 'sensed_by'
    dst_uid         TEXT NOT NULL REFERENCES twin_entities (uid) ON DELETE CASCADE,
    layer           TEXT NOT NULL,          -- 이 관계를 소유한 레이어 ('mech', 'elec', 'ctrl' 등)
    meta            TEXT NOT NULL DEFAULT '{}', -- JSON: 핀번호, 케이블 규격, 포트 등
    PRIMARY KEY (src_uid, rel_type, dst_uid)
);
CREATE INDEX idx_twin_rel_src ON twin_relations (src_uid);
CREATE INDEX idx_twin_rel_dst ON twin_relations (dst_uid);

-- 4. 실시간 증분 동기화 패치 로그 (오프라인 재접속 시 last_seq 이후만 자동 Catch-up)
CREATE TABLE twin_patches_ts (
    ts              INTEGER NOT NULL,       -- Unix ms
    seq             INTEGER NOT NULL,       -- 단조 증가 프로젝트 리비전 시퀀스
    project_id      INTEGER NOT NULL,
    entity_uid      TEXT NOT NULL,
    layer           TEXT NOT NULL,
    op              TEXT NOT NULL CHECK (op IN ('upsert', 'patch', 'orphan', 'rebind', 'delete')),
    actor_id        INTEGER NOT NULL,
    patch_json      TEXT NOT NULL           -- RFC 6902 JSON Patch 또는 변경 필드 델타
) USING timeseries WITH (time_column = ts, block_rows = 256);
```

### 실전 쿼리 예시: "전장 부서에 미배선 기구 장치 자동 알림"
```sql
-- 기구 레이어(mech)에 등록된 액추에이터/센서 중 전장 레이어(elec)가 아직 없는 엔티티 즉시 탐지
SELECT e.uid, e.kind, e.display_name, m.data->>'$.position' AS pos
  FROM twin_entities e
  JOIN twin_layers m ON m.entity_uid = e.uid AND m.layer = 'mech'
  LEFT JOIN twin_layers el ON el.entity_uid = e.uid AND el.layer = 'elec'
 WHERE e.project_id = :prj_id
   AND e.status = 'active'
   AND e.kind IN ('cylinder', 'sensor', 'motor', 'robot', 'valve')
   AND el.entity_uid IS NULL;
```

### 실전 쿼리 예시: "특정 24V 파워서플라이가 끊어졌을 때 영향받는 PLC/로봇/공정 탐색 (`graph_walk`)"
```sql
SELECT w.node AS affected_uid, w.depth, e.display_name, e.kind
  FROM graph_walk('twin_relations', 'dst_uid', 'src_uid', 'ent:psu_24v_01', 5, 'out') w
  JOIN twin_entities e ON e.uid = w.node
 ORDER BY w.depth;
```

---

## 4. 실시간 공동작업을 성공시키는 4대 핵심 안전장치

파일 복사를 없애고 실시간으로 묶을수록 **현업에서 반드시 마주치는 4가지 함정**을 설계 단계에서 먼저 막아두어야 합니다.

### ① 불변 엔티티 ID 유지 (Persistent Identity)
- `Kreate`에서 브래킷 두께를 고치거나 실린더를 이동해도 **`entity_uid`가 바뀌면 안 됩니다.**
- 3D 메쉬의 세부 면/버텍스 인덱스가 변하더라도, **부품·조립체·조인트·센서 마운트 포인트 단위**에 영구 UUID를 부여하고 `.kreate` 내부에 보존해야 전장·제어·시뮬 레이어가 절대 끊어지지 않습니다.

### ② 2단 동기화 정책 (60fps 뷰 스트림 vs 커밋 기반 시맨틱 동기화)
- 기구 담당자가 마우스로 로봇을 1초에 60번 끌고 다니는 동안 전장·제어 화면이 매 프레임마다 흔들리면 작업이 불가능합니다.
- **시각(3D) 스트림**: `kreate-relay`를 통해 `KYNEX` 뷰어에는 실시간 반영(선택적 Live Follow 토글).
- **시맨틱 레이어(`BangDB` 패치)**: 기구에서 **속성 확정 / 저장(Ctrl+S) / 변경 반영 버튼** 시점에 원자적 트랜잭션(`seq + 1`)으로 전 부서에 전파합니다.

### ③ 삭제 보호 & 재바인딩 (Soft Orphan & Rebind UX)
- 기구 부서가 실린더 모델을 신형으로 교체하려고 기존 실린더를 삭제했을 때, 전장 부서가 공들여 작성한 배선과 제어 부서의 PLC 로직이 같이 삭제되면 대형 사고가 납니다.
- 기구에서 삭제된 엔티티는 즉시 `DELETE`하지 않고 **`status = 'orphaned'`** 로 전환합니다. 전장·제어 화면에는 **"기구 삭제됨 (재연결 필요)"** 상태로 남아, 담당자가 새로 추가된 실린더에 드래그 앤 드롭으로 **`Re-bind`**하면 기존 배선·PLC 태그·FSM 로직을 그대로 승계할 수 있습니다.

### ④ 검증 시점의 일관성 확보 (MVCC Checkpoint / View-at-Seq)
- "최신 파일로 공동작업"하는 도중에도, **"지금 이 시점(`seq = 142`) 기준으로 FAT 가상 시운전과 공식 보고서를 확정하자"**는 순간이 반드시 필요합니다.
- 파일을 복사하는 대신 `BangDB`의 **`seq` 번호(체크포인트)**를 태깅하면, 설계 부서는 계속 `seq = 143, 144...`로 다음 작업을 진행하고, QA/문서화 부서는 `seq = 142` 스냅샷 뷰를 기준으로 흔들림 없이 공식 검증과 보고서 출력을 마칠 수 있습니다.

---

## 5. 이 비전을 완성하기 위해 지금 가장 중요한 프로그램 2가지

"기구 → 전장 → 제어 → 시뮬레이션"의 완벽한 Seamless 연결 관점에서 보면, 기존 보유 앱에 더해 아래 2가지가 핵심 퍼즐입니다.

1. **`KOrchestra Live Hub` (`BangDB` + Live Sync Relay + MCP Hub)**:
   - 모든 앱이 접속해 `twin_entities` / `twin_layers` / `twin_patches_ts`를 실시간 구독·발행하는 심장부.
2. **레이어 네이티브 전장 설계 앱 (`KElec`)**:
   - 기구 파일 복사 없이 `KOrchestra`에서 `layer:mech`의 액추에이터·센서를 실시간 목록으로 받아 바로 결선·단자대·안전회로·공압 회로를 그리고 `layer:elec`에 기록하는 전용 앱 *(기존 `ezBoard`의 회로도/자동배선/AI 엔진을 산업용 전장 심볼로 확장하면 매우 빠르게 시작 가능)*.
