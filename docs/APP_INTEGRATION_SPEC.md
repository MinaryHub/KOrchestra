# KOrchestra 타 앱 배포·연동 규격서 (App Integration Spec)

이 문서는 **`KOrchestra Live Hub` + `KAgent`**와 실시간 Zero-Copy 공동작업을 하기 위해 각 개별 앱(`Kreate`, `PanelCraft AI`, `KStruct`, `FactoryBuilder`/`vPLC`, `KYNEX`/`RobotEmulator`, `Kite-Writer`)에 구현·배포해야 할 프로토콜, JSON 스키마, 체크리스트를 정리한 가이드입니다.

> **핵심 원칙**: 다른 부서 파일을 복사(Copy)하거나 수동 Export/Import하지 않습니다.
> 모든 앱은 `BangDB`의 **공유 엔티티(`entity_uid`)** 위에 **자기 부서 레이어만 쓰고(Write)**, 타 부서 레이어는 **실시간 구독(Read/Notify)**합니다.

---

## 1. 연동 구조 (3가지 통신 방향)

| 방향 | 프로토콜 | 설명 |
|---|---|---|
| **① Hub → 앱 (명령 수신)** | 로컬 MCP (`stdio` 또는 `HTTP`) ← `KAgent` 중계 | 각 앱이 기존에 지원하는 MCP 서버를 `KAgent`에 등록하면 `/mcp/{dept}`에 `app.<앱이름>.<도구>`로 자동 노출됨 |
| **② Hub → 앱 (실시간 변경 수신)** | JSON-RPC 2.0 Notification (`notifications/twin_patch`) | 타 부서가 엔티티/레이어를 수정하면 `KAgent`가 프로젝트 SSE를 받아 로컬 앱의 MCP `stdin` 또는 `HTTP`로 즉시 푸시 |
| **③ 앱 → Hub (레이어 쓰기·조회)** | `POST http://<hub>:8070/mcp/<dept>` (JSON-RPC 2.0) | 각 앱이 자기 부서 스코프의 Virtual MCP로 `twin.patch_layer`, `twin.link_relation`, `workflow.open_ncr` 등을 직접 호출 |

---

## 2. 모든 앱이 지켜야 할 3대 공통 규약

### 규약 ① Persistent Entity UID (불변 식별자)
- 설비·실린더·센서·로봇·제어반·브래킷 등 공유 대상은 최초 생성 시 불변 `entity_uid`를 부여합니다.
  - 권장 형식: `ent:<kind>_<short_id>` (예: `ent:cyl_stopper_01`, `ent:plc_panel_01`, `ent:robot_ur5e_01`) 또는 UUIDv7
- **절대 규칙**: 기구 형상·치수·위치가 수정되어도 `entity_uid`를 새로 발급하지 않습니다. 삭제 시에도 Hard Delete 대신 `twin.orphan_entity`로 전환합니다.

### 규약 ② `notifications/twin_patch` 실시간 수신 포맷
타 부서에서 변경이 발생하면 `KAgent`가 로컬 앱 MCP로 아래 JSON-RPC 2.0 Notification(응답 불필요, `id` 없음)을 전송합니다.

```json
{
  "jsonrpc": "2.0",
  "method": "notifications/twin_patch",
  "params": {
    "ts": 1764400000000,
    "seq": 14,
    "project_id": 1,
    "entity_uid": "ent:cyl_stopper_01",
    "layer": "mech",
    "op": "patch",
    "actor_id": 2,
    "patch_json": {
      "stroke_mm": 80,
      "position_mm": [250, 200, 0]
    }
  }
}
```

- `op` 종류: `"upsert"` (신규 엔티티), `"patch"` (레이어 속성 변경), `"relation"` (연결 추가/수정), `"orphan"` (기구 삭제 경고), `"rebind"` (대체 엔티티로 레이어 이관)
- 앱이 오프라인이었다가 다시 켜진 경우: `twin.delta_since(project_id, last_seq)`를 호출해 누락된 패치만 증분 복구합니다.

### 규약 ③ 공통 MCP 도구 5종 (`mhub.*` Profile)
각 앱 고유 MCP 도구 외에 아래 5개 도구를 공통 이름으로 노출하면 오케스트레이터·AI 에이전트가 앱 종류에 관계없이 동일하게 제어할 수 있습니다.

| 도구명 | 역할 | 입력 (필수) | 출력 핵심 필드 |
|---|---|---|---|
| `mhub.info` | 앱 버전·열린 파일·지원 기능 확인 | `{}` | `{ app, version, open_file, busy }` |
| `mhub.artifact_import` | 참조 URI+해시로 모델/파일 열기 (바이너리 직접 전송 금지) | `{ uri, sha256 }` | `{ ok, imported_nodes }` |
| `mhub.artifact_export` | 지정 경로로 표준 포맷+메타 추출 | `{ format, out_path }` | `{ ok, uri, sha256, metrics }` |
| `mhub.job_start` / `mhub.job_status` | 비동기 장기 작업(해석/시뮬/빌드) 실행 및 상태 조회 | `{ action, params }` / `{ job_id }` | `{ job_id, state, progress, result_uri }` |
| `mhub.snapshot` | 현재 화면/3D/회로/응력맵 PNG 저장 | `{ view, out_path }` | `{ ok, image_uri }` |

---

## 3. 앱별 배포·구현 체크리스트 및 표준 레이어 스키마

### 3.1 `Kreate` (기구설계 부서 · `/mcp/design` · `layer:mech` 독점 쓰기)
- **전송**: `stdio` (`kreate-mcp`)
- **구현 항목**:
  1. 씬 노드/어셈블리 속성에 `entity_uid` 영구 보존 (`.kreate` 파일 내부 저장)
  2. 저장(Ctrl+S) 또는 부품 확정 시 `POST /mcp/design` → `twin.patch_layer` 호출 (3D 드래그 중 60fps는 기존 `kreate-relay` 유지, 시맨틱 패치는 커밋/저장 시 송출)
  3. 부품 삭제 시 `twin.orphan_entity(project_id, entity_uid, reason)` 호출 (전장·제어 데이터 보호)
  4. `notifications/twin_patch` 수신 시 `layer == "cae"`(안전율 경고) 또는 `layer == "elec"`(배선 완료 배지)를 3D 뷰포트 인스펙터에 표시
- **`layer:mech` 권장 JSON 스키마**:
  ```json
  {
    "cad_node_id": "assy_cell/stopper_01",
    "position_mm": [250.0, 200.0, 0.0],
    "rotation_deg": [0.0, 0.0, 90.0],
    "stroke_mm": 80.0,
    "material": "SUS304",
    "mass_kg": 1.45,
    "mount_points": ["M6_4x"]
  }
  ```

### 3.2 `PanelCraft AI` (`knoxxr/panelcraft-ai`, v0.8.0 · `/mcp/elec` · `layer:elec` 독점 쓰기)
> `PanelCraft AI`는 이미 **MCP (`2025-03-26`) Stdio(`python3 -m backend.mcp_server`) 및 Streamable HTTP(`POST /mcp` + Bearer JWT)**, 12개 전장 엔지니어링 도구, 6개 PLC 벤더 I/O, IEC 60909/60890 검증, EPLAN AML/PLCopen TC6 XML/ST 출력까지 완비하고 있어 **`KAgent`로 즉시 연결**됩니다.

- **전송**:
  - **HTTP (권장)**: `url: "http://127.0.0.1:8000/mcp"`, `auth_token: "<JWT>"` (`KAgent`의 `auth_token` 자동 지원)
  - **Stdio**: `command: "python3"`, `args: ["-m", "backend.mcp_server"]`, `cwd: "/path/to/panelcraft-ai"`
- **이미 존재하는 PanelCraft AI MCP 도구 ↔ KOrchestra Zero-Copy 매핑**:
  | KOrchestra 이벤트 / 요구 | PanelCraft AI 기존 MCP 도구 | 연동 방식 |
  |---|---|---|
  | `Kreate`가 `layer:mech`에 실린더·모터·컨베이어·로봇 추가 | `add_load_unit` (`tag = entity_uid`, 종류: `solenoid_group`/`motor_inv`/`servo`/`sensor_group`) | `notifications/twin_patch` 수신 시 미배선 장치 패널에 자동 후보 생성 |
  | 전장 I/O·단자대·케이블 길이 확정 | `get_bom_and_io_schedule` | 결과를 `twin.patch_layer(layer="elec")` + `twin.link_relation(wired_to/powered_by)`로 송출 |
  | IEC 60909/60890 · 2D 배치 충돌 검증 | `run_engineering_verification` (`ERC-005`/`006`, `LAY-001`) | 치명적 오류 발생 시 `workflow.open_ncr(severity="blocker")` 자동 발행 |
  | `FactoryBuilder`/`vPLC` 제어 로직 연계 | `export_engineering_artifact` (`plcopen_xml`, `plc_st`, `io_csv`, `terminals_csv`) & `generate_plc_interlock_st` | 제어 부서(`PROG`)가 파일 복사 없이 참조 URI + `layer:elec` I/O 주소로 바로 바인딩 |
  | `Kite-Writer` 문서화 연계 | `export_engineering_artifact` (`bom_csv`, `fat_md`, `dxf`, `eplan_aml`) | 문서 부서(`DOCS`)가 최신 전장 BOM·FAT 초안을 자동 수집 |
- **`panelcraft-ai` 쪽에 추가할 최소 4가지**:
  1. `backend/mcp_server.py`에 `notifications/twin_patch` 수신 핸들러 추가 (`layer == "mech"` 변경 시 미배선 후보 갱신, `op == "orphan"` 시 "기구 삭제됨 — Re-bind 필요" 경고 표시)
  2. `load_unit.tag` ↔ `entity_uid` 1:1 매핑 필드 유지 (기구 수정 시에도 배선 유지)
  3. SSOT 재계산/저장 완료 시 `POST <korchestra>/mcp/elec` → `twin.patch_layer(layer="elec")` 자동 푸시 옵션
  4. UI에서 고아(orphaned) 부하를 새 기구 장치로 재연결 시 `twin.rebind_entity` 호출
- **`layer:elec` 권장 JSON 스키마 (`PanelCraft AI` 출력 기준)**:
  ```json
  {
    "panelcraft_project_id": "PRJ-BAT01",
    "load_tag": "CONV_05",
    "load_type": "solenoid_group",
    "plc_vendor": "LS Electric",
    "plc_channel": "DO0.0 / DI0.0,DI0.1",
    "terminal": "TB1-12",
    "voltage": "24VDC",
    "breaker": "-Q3 (MCB 6A)",
    "cable_spec": "CVV-4C-0.75sq",
    "cable_length_m": 4.2,
    "erc_status": "pass",
    "estop_group": "ZONE_A"
  }
  ```

### 3.3 `KStruct` (구조해석 부서 · `/mcp/cae` · `layer:cae` 독점 쓰기)
- **전송**: `stdio` (`kstruct --mcp`)
- **구현 항목**:
  1. `notifications/twin_patch` (`layer == "mech"`) 수신 시 해당 `entity_uid` 해석 항목을 "재해석 필요" 표시 (또는 AI 워커 모드에서 자동 Headless 해석 실행)
  2. 해석 완료 후 `twin.patch_layer(layer="cae")`로 안전율·응력·판정·리포트 URI 기록
  3. `safety_factor < project.requirements.min_safety_factor`이면 `workflow.open_ncr(kind="NCR", severity="blocker", to_dept="DESIGN", target_entity=uid, ...)` 자동 발행 (→ `BangDB` 트리거가 Stage-Gate 승인을 자동 차단)
  4. 설계 보강 후 재해석 합격 시 기존 NCR을 `workflow.update_ncr(cr_id, "verified")`로 전환
- **`layer:cae` 권장 JSON 스키마**:
  ```json
  {
    "safety_factor": 2.4,
    "max_von_mises_mpa": 98.2,
    "max_disp_mm": 0.14,
    "verdict": "pass",
    "report_uri": "fea/cyl_stopper_01_report.pdf",
    "colormap_uri": "fea/cyl_stopper_01_vm.png"
  }
  ```

### 3.4 `FactoryBuilder` + `vPLC` (제어·프로그래밍 부서 · `/mcp/prog` · `layer:ctrl` 독점 쓰기)
- **전송**: `stdio` 또는 `http`
- **구현 항목**:
  1. **전장 I/O 자동 유입**: `twin.query_unbound_ctrl(project_id)` 및 `notifications/twin_patch` (`layer == "elec"`) 구독 → 전장 부서가 배선한 `valve`/`sensors`/`plc_channel`로부터 PLC 태그·FSM 입력 심볼 자동 생성 (엑셀 I/O 표 복사 제거)
  2. **기구 변경 연동**: `layer == "mech"`의 `stroke_mm` 변경 수신 시 타임아웃/인터록 경고 표시
  3. **제어 정의 확정 송출**: `twin.patch_layer(layer="ctrl")` + `twin.link_relation(rel_type="driven_by")` 호출
  4. **가상 시운전 파형 로깅**: SIL 실행 중 주요 I/O 신호 변화를 `sim.record_plc_signal` (대량 고속 적재 시 `POST /bangdb/batch` → `plc_signal_ts`)로 저장
- **`layer:ctrl` 권장 JSON 스키마**:
  ```json
  {
    "plc_symbol": "CYL01_FWD_CMD",
    "sensor_symbols": ["CYL01_LS_FWD", "CYL01_LS_BWD"],
    "protocol": "modbus_tcp",
    "endpoint": "127.0.0.1:1502",
    "modbus_coil": 10,
    "opcua_node": "ns=2;s=Cell01.CYL01_FWD",
    "fsm_state": "ST_CLAMP",
    "timeout_s": 3.0
  }
  ```

### 3.5 `KYNEX` + `RobotEmulator` (시뮬레이션 부서 · `/mcp/sim` · `layer:sim` 독점 쓰기)
- **전송**: `KYNEX` (`http` 또는 `stdio`), `RobotEmulator` (`http` `/mcp`)
- **구현 항목**:
  1. **Zero-Copy 자동 바인딩**: 시작 시 `twin.list_entities(project_id)`를 읽어 `mech`(형상·스트로크) + `elec`(센서/밸브) + `ctrl`(Modbus/OPC UA 주소)를 합성 → PLC 매핑 테이블을 수동 입력 없이 자동 구성
  2. 3D 실시간 형상은 기존 `kreate-relay`(TCP 7878) 그대로 유지하고, 시맨틱 패치(`notifications/twin_patch`)로 스트로크·I/O 주소 변경 즉시 반영
  3. 시뮬레이션 KPI(UPH, 사이클타임, 충돌 횟수)를 `sim.record_kpi`로 `BangDB` `sim_kpi_ts`에 스트리밍 + `twin.patch_layer(layer="sim")` 갱신
  4. 충돌 감지 시 `workflow.open_ncr(kind="ECO", severity="major", to_dept="DESIGN", ...)` 발행, 100사이클 FAT 통과 시 `workflow.create_checkpoint` 호출
- **`layer:sim` 권장 JSON 스키마**:
  ```json
  {
    "uph": 128.0,
    "cycle_time_s": 28.1,
    "collisions": 0,
    "bottleneck_station": "ST_WELD_02",
    "vplc_bound": true
  }
  ```

### 3.6 `Kite-Writer` (문서화 부서 · `/mcp/docs` · `layer:doc` 독점 쓰기)
- **전송**: `stdio` (`Kite --mcp`)
- **구현 항목**:
  1. **라이브 컨텍스트 수집**: `POST /mcp/docs` → `docs.collect_live_context(project_id)` 호출로 프로젝트의 최신 BOM·I/O 리스트·안전율·UPH·NCR·Gate 상태를 단일 JSON으로 수신
  2. **누름틀(필드명) 자동 바인딩**: 문서 템플릿의 누름틀(`{{ent:cyl_stopper_01.mech.stroke_mm}}`, `{{ent:cyl_stopper_01.elec.terminal}}` 등) 및 표를 **변경 추적(Track Changes) 제안**으로 갱신
  3. `notifications/twin_patch` 수신 시 문서 상단에 `"설계/전장/제어 변경 N건 반영 가능"` 배지 표시
  4. 문서 동기화·결재 완료 시 `twin.patch_layer(layer="doc")`로 문서 번호와 기준 `seq` 기록
- **`layer:doc` 권장 JSON 스키마**:
  ```json
  {
    "doc_ref": "FAT-2026-CELL01-R03",
    "doc_uri": "docs/cell01_design_and_fat.hwpx",
    "bound_fields": ["mech.stroke_mm", "elec.terminal", "ctrl.plc_symbol", "sim.uph"],
    "synced_seq": 42
  }
  ```

---

## 4. 부서 PC 배포 절차 (`KAgent` 연결)

각 부서 PC에 `kagent` 바이너리와 아래 `kagent.json`을 배치하면 즉시 중앙 `KOrchestra Live Hub`에 편입됩니다.

```json
{
  "hub_url": "http://<korchestra-server>:8070",
  "agent_id": "kagent-elec-ws01",
  "dept_code": "ELEC",
  "project_id": 1,
  "apps": [
    {
      "name": "panelcraft",
      "transport": "http",
      "url": "http://127.0.0.1:8000/mcp",
      "auth_token": "<optional-jwt>"
    }
  ]
}
```

### 연결 검증 3단계
1. `GET http://<hub>:8070/api/agents` → 해당 PC `agent_id`의 `"connected": true` 및 발견된 도구 개수 확인
2. `POST http://<hub>:8070/mcp/<dept>` (`method: "tools/list"`) → `app.<앱이름>.<도구>` 자동 노출 확인
3. 대시보드(`http://<hub>:8070/`) 우측 **"연결된 부서 PC (KAgent)"** 카드 및 **`/bangdb/`** `agent_presence` 테이블에서 실시간 상태 확인
