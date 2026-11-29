# MCP-Native 부서형 오케스트레이션 명세서

모든 앱(`Kreate`, `KStruct`, `KYNEX`, `vPLC`, `FactoryBuilder`, `Kite-Writer`, `RobotEmulator`)이 **MCP(Model Context Protocol)**를 지원하므로, 개별 앱마다 별도 CLI 래퍼나 전용 어댑터를 구현할 필요 없이 **MCP를 통합 제어 버스(Control Plane)**로 채택할 수 있습니다.

---

## 1. 핵심 설계 원칙: Control Plane(MCP) vs Data Plane(Native) 분리

MCP만으로 모든 데이터를 흘리면 대용량 CAD 파일과 밀리초 단위 PLC 통신에서 병목이 생깁니다. **명령·조율은 MCP**, **실시간·대용량 데이터는 기존 네이티브 경로**로 명확히 분리합니다.

```mermaid
flowchart TD
    subgraph ACTORS["부서별 작업자 & AI 에이전트"]
        PM["PM (인간 / PM 에이전트)"]
        D_DES["설계 부서\n(Virtual MCP: /mcp/design)"]
        D_CAE["해석 부서\n(Virtual MCP: /mcp/cae)"]
        D_SIM["시뮬레이션 부서\n(Virtual MCP: /mcp/sim)"]
        D_PRG["프로그래밍 부서\n(Virtual MCP: /mcp/prog)"]
        D_DOC["문서화 부서\n(Virtual MCP: /mcp/docs)"]
    end

    subgraph HUB["KOrchestra Server (Go + BangDB)"]
        V_MCP["MCP Hub & Router\n(부서별 RBAC · 도구 스코프 · 감사 로그)"]
        WF["워크플로우 · ECO · Stage-Gate 엔진"]
        BDB["BangDB\n(관계형 · CLOSURE · Memory · Timeseries)"]
        V_MCP <--> WF
        WF <--> BDB
        V_MCP -- "모든 MCP 호출 자동 기록" --> BDB
    end

    subgraph AGENTS["부서 PC / 실행 노드 (KAgent: stdio/pipe <-> TLS MCP Proxy)"]
        A1["Kreate MCP"]
        A2["KStruct MCP"]
        A3["KYNEX MCP"]
        A4["vPLC + FactoryBuilder MCP"]
        A5["Kite-Writer MCP"]
    end

    subgraph DATA["Data Plane (고속 · 대용량 · 실시간)"]
        GIT["Git + LFS (CAD · KST · HWPX 파일 본체)"]
        RELAY["kreate-relay (TCP 7878 실시간 3D 동기화)"]
        BUS["Modbus TCP / OPC UA (실시간 가상 시운전 I/O)"]
    end

    PM & D_DES & D_CAE & D_SIM & D_PRG & D_DOC <--> V_MCP
    V_MCP <-- "Control Plane (MCP JSON-RPC)" --> A1 & A2 & A3 & A4 & A5

    A1 -. "참조 URI (Pass-by-Reference)" .- GIT
    A2 & A3 & A4 & A5 -. "참조 URI" .- GIT
    A1 == "실시간 씬 패치" ==> RELAY ==> A3
    A3 <== "20~50ms I/O 교환" ==> BUS <== "실시간 제어" ==> A4
    BUS -. "파형 벌크 적재" .-> BDB
```

### 3대 아키텍처 규칙
1. **Pass-by-Reference (바이너리 직접 전송 금지)**: STEP, `.kreate`, `.kst`, `.hwpx`, 고해상도 PNG 본체를 MCP JSON(base64)에 넣지 않고, **`project_id` + `release_id` + 파일 경로/URI + SHA-256 해시**만 주고받습니다.
2. **비동기 장기 작업 규약 (Async Job Pattern)**: `KStruct` FEA 해석이나 `KYNEX` 장시간 시뮬레이션은 동기 호출 타임아웃을 피하기 위해 `start_job → job_id 반환 → 완료 알림/폴링 → 결과 URI 조회` 패턴으로 통일합니다.
3. **전수 감사(Audit by Default)**: 모든 부서(사람·AI 불문)의 MCP 호출은 `KOrchestra MCP Hub`를 경유하면서 `BangDB`의 `job_events_ts`에 자동 기록됩니다.

---

## 2. 부서별 Virtual MCP 스코프 & 권한 격리 (RBAC)

모든 앱의 MCP 도구를 한 번에 열면 도구가 수백 개로 폭증해 AI 에이전트가 혼선을 겪고, 타 부서 산출물을 잘못 수정할 위험이 생깁니다. `KOrchestra MCP Hub`가 **부서별 가상 MCP 엔드포인트**를 동적으로 필터링해 제공합니다.

| 부서 엔드포인트 | 쓰기 허용 MCP 도구 (Write) | 읽기 전용 MCP 도구 (Read-only) | 오케스트레이터 공통 MCP 도구 |
|---|---|---|---|
| `/mcp/pm` | 프로젝트 생성, 요구사항 설정, Gate 승인/반려, 부서 업무 할당 | 전 부서 요약·KPI·리포트 조회 | `orchestra.gate_*`, `orchestra.dispatch_task`, `orchestra.impact_dag` |
| `/mcp/design` | `kreate.*` (모델링·수정·Export) | `kstruct.get_result`, `kynex.get_collisions` | `orchestra.publish_release`, `orchestra.resolve_ncr` |
| `/mcp/cae` | `kstruct.*` (메시·경계조건·해석·리포트) | `kreate.get_scene`, `kreate.export_step` | `orchestra.adopt_handoff`, `orchestra.open_ncr`, `orchestra.publish_release` |
| `/mcp/sim` | `kynex.*`, `robot_emulator.*` | `kreate.*`(읽기), `vplc.list_tags` | `orchestra.propose_io_contract`, `orchestra.open_ncr`, `orchestra.start_sim_session` |
| `/mcp/prog` | `factorybuilder.*`, `vplc.*` | `kynex.get_state`, `kynex.get_kpi` | `orchestra.approve_io_contract`, `orchestra.run_sil_test`, `orchestra.publish_release` |
| `/mcp/docs` | `kite_writer.*` (문서 편집·누름틀 바인딩·변경 추적) | 전 부서 `*.get_summary`, `*.snapshot` | `orchestra.collect_report_context`, `orchestra.submit_for_approval` |

> [!TIP]
> **PM 에이전트와 부서 에이전트의 계층 분리**
> 최상위 PM 오케스트레이터는 `kreate.extrude` 같은 저수준 도구를 절대 직접 보지 않습니다. 대신 `orchestra.dispatch_task(dept="DESIGN", ...)`처럼 **부서 단위 고수준 도구**만 호출하고, 실제 실행은 해당 부서의 사람 또는 부서 전담 AI 에이전트가 자기 스코프의 MCP로 처리합니다.

---

## 3. MinaryHub 공통 MCP 프로필 (각 앱 최소 표준 규약)

각 앱이 이미 고유의 MCP 도구를 갖고 있더라도, 아래 **5가지 공통 규약(MinaryHub Engineering MCP Profile)**만 추가로 맞추면 오케스트레이터가 새 앱(예: 추후 `KElec`, `KDraft`, `KScope`)을 **코드 수정 없이 플러그인처럼 자동 편입**할 수 있습니다.

| 표준 도구명 | 역할 | 표준 입력 (예시) | 표준 출력 (JSON) |
|---|---|---|---|
| `mhub.info` | 앱 이름·버전·열린 프로젝트·지원 포맷·헬스 상태 조회 | `{}` | `{ app, version, open_file, capabilities, busy }` |
| `mhub.artifact_import` | 오케스트레이터가 전달한 상위 부서 산출물(URI+해시) 불러오기 | `{ uri, sha256, role, options }` | `{ ok, imported_nodes, warnings }` |
| `mhub.artifact_export` | 현재 작업을 타 부서 인계용 표준 포맷 + 메타데이터로 내보내기 | `{ format, out_path, include_meta }` | `{ ok, uri, sha256, metrics_json }` |
| `mhub.job_start` / `mhub.job_status` | 해석·시뮬레이션·SIL 테스트·문서 빌드 등 비동기 작업 실행 및 조회 | `{ action, params }` / `{ job_id }` | `{ job_id, state, progress, result_uri, summary }` |
| `mhub.snapshot` | 현재 뷰포트·응력맵·레이아웃·FSM·문서 미리보기 PNG 추출 | `{ view, width, height, out_path }` | `{ ok, image_uri, caption }` |

---

## 4. `KAgent` (로컬 MCP 브리지 & 앱 라이프사이클 관리자)

현재 `Kreate`(`kreate-mcp`)와 `Kite-Writer`(`Kite --mcp`)는 로컬 `stdio` / 이름 있는 파이프(Named Pipe) 기반입니다. 여러 부서 PC에 흩어진 앱들을 중앙 `KOrchestra Server`에 묶기 위해 부서 PC에 상주하는 경량 Go 데몬 **`KAgent`**가 다음 4가지를 담당합니다.

1. **MCP 전송 계층 변환**: 로컬 `stdio` / `named pipe` / `localhost` MCP 서버 ↔ 중앙 `KOrchestra Server` 간 **TLS WebSocket / Streamable HTTP 양방향 중계**
2. **On-demand 앱 기동**: MCP 요청이 들어왔는데 해당 앱(예: `KStruct` 또는 `Kite-Writer`)이 꺼져 있으면 자동으로 백그라운드(또는 지정 화면)에서 실행한 뒤 MCP 파이프에 연결
3. **Git 워크스페이스 동기화**: 핸드오프 수신(`Adopt`) 시 지정된 Git 커밋/릴리스 태그를 로컬 작업 폴더에 체크아웃하고 앱의 `mhub.artifact_import` 호출
4. **Heartbeat 보고**: 5초마다 설치된 앱 버전과 실행 가능 상태를 `BangDB`의 인메모리 테이블(`agent_presence`)에 갱신

---

## 5. "전 앱 MCP 지원"으로 달라지는 개발 우선순위

모든 앱이 이미 MCP를 지원한다는 점 덕분에 **초기 개발량이 절반 이하로 줄어듭니다.**

- **더 이상 별도로 만들 필요 없는 것**:
  - 앱별 개별 CLI 래퍼 / 파서 / 커스텀 IPC 브리지
- **가장 먼저 만들면 바로 동작하는 MVP 3종**:
  1. **`KOrchestra Server` (Go + `BangDB`)**: 부서/권한/핸드오프/ECO/Gate 엔진 + 부서별 Virtual MCP Hub
  2. **`KAgent` (Go 경량 트레이 데몬)**: 로컬 앱 MCP(`stdio`/pipe/HTTP) ↔ 중앙 서버 프록시 + Git 동기화
  3. **기존 6개 앱 MCP에 `mhub.*` 공통 도구 5개 추가**: 이 5개만 맞춰두면 `Kreate → KStruct → KYNEX ↔ vPLC/FactoryBuilder → Kite-Writer` 전 구간이 하나의 표준 프로토콜로 연결됨
