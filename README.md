# KOrchestra Live Hub

`Kreate`(3D CAD) · `KStruct`(구조해석) · `PanelCraft AI/ezBoard`(전장) · `FactoryBuilder/vPLC`(제어) · `KYNEX`(시뮬레이션) · `Kite-Writer`(문서화)를 **파일 복사 없이(Zero-Copy) 실시간 공동작업**으로 묶는 부서 기반 엔지니어링 오케스트레이터 프로토타입입니다.

외부 데이터베이스 의존성 없이 순수 Go + **[BangDB](https://github.com/MinaryHub/BangDB)** 단일 엔진으로 구동됩니다.

## 핵심 기능

- **Zero-Copy 엔티티-레이어 모델 (`BangDB`)**: 모든 설비·부품이 불변 `entity_uid`로 존재하고, 6개 부서가 자기 오버레이 레이어(`mech`, `cae`, `elec`, `ctrl`, `sim`, `doc`)만 쓰기·타 부서 레이어는 실시간 구독
- **부서별 Virtual MCP Hub (`/mcp/{pm|design|cae|elec|prog|sim|docs}`)**: JSON-RPC 2.0 Streamable HTTP 기반 RBAC 도구 스코프 격리 및 모든 MCP 호출의 `BangDB` 시계열(`job_events_ts`) 자동 감사 기록
- **실시간 SSE Sync Bus & Delta Catch-up (`/api/projects/{id}/events?last_seq=N`)**: 변경 패치를 전 부서 클라이언트에 즉시 브로드캐스트, 오프라인 재접속 시 누락 패치 자동 복구
- **BangDB 네이티브 기능 전면 활용**:
  - `CREATE CLOSURE` (`dept_tree`, `artifact_dag`) — 조직도 계층 조회, 순환 의존성 차단, Stale 자동 전파
  - `graph_walk` — 기구·전장·제어 관계 그래프 영향권 탐색
  - `CREATE TRIGGER` + `RAISE(ABORT)` — 미해결 blocker NCR 또는 Stale 산출물 존재 시 Stage-Gate 승인 DB 레벨 차단
  - `USING memory` — 부서 PC 에이전트(`KAgent`) 실시간 접속 상태·편집 락
  - `USING timeseries` + `time_bucket()` — 가상 시운전 KPI·PLC 신호 파형·MCP 감사 로그
  - `httpapi.New` 마운트 (`/bangdb/`) — **BangDB Manager** 즉시 연결
- **자동 연동 엔진 (Auto-Sync Rules)**: `layer:mech`(설계) 변경 감지 시 연결된 **`PanelCraft AI`** (`add_load_unit` → `get_bom_and_io_schedule` → `run_engineering_verification` → `layer:elec` 자동 반영 + ERC 오류 시 NCR 자동 발행) 및 **`KYNEX`** (`place_equipment` / `move_equipment` / `remove_equipment` → `layer:sim` + KPI 시계열 + 충돌 시 ECO 자동 발행)를 파일 복사 없이 자동 오케스트레이션
- **안전장치**: Soft Orphan & Re-bind(기구 삭제 시 전장·제어 데이터 보존 후 재연결), 파일 복사 없는 `seq` 체크포인트

## 빠른 실행

```bash
# 1. 단위 및 전 부서 + KAgent + Auto-Sync E2E 통합 테스트
go test -v -race ./...

# 2. 데모 프로젝트 포함 중앙 Hub 실행 (Auto-Sync 기본 ON)
go run ./cmd/korchestra -demo -addr 127.0.0.1:8070

# 2-b. 팀 운영 모드 (부서별 Bearer 토큰 자동 발급 + HTTPS 선택)
go run ./cmd/korchestra -demo -auth-auto -addr 0.0.0.0:8070
# 또는 직접 지정: -auth-tokens "PM=pm-sec,DESIGN=des-sec,ELEC=elec-sec" -tls-cert cert.pem -tls-key key.pem

# 3. 부서 PC에서 KAgent 실행 (로컬 stdio / HTTP MCP 앱을 중앙 Hub에 연결)
go run ./cmd/kagent -config kagent.example.json -token "<dept-token>"
# 또는 CLI 플래그로 바로 연결:
go run ./cmd/kagent -hub http://127.0.0.1:8070 -token "<dept-token>" -dept DESIGN -project 1 \
  -stdio kreate=/path/to/kreate-mcp \
  -http robot-emulator=http://127.0.0.1:3000/mcp
```

실행 후 접속 주소:
- **실시간 부서 관제 대시보드**: `http://127.0.0.1:8070/` (프로젝트 생성·전환, 부서별 탭, Orphan/Re-bind, ECO/NCR, Stage-Gate 승인, UPH KPI 차트, BangDB 감사 로그)
- **BangDB HTTP API / 웹 콘솔 (BangDB Manager 연동)**: `http://127.0.0.1:8070/bangdb/`
- **부서별 Virtual MCP 엔드포인트**: `POST http://127.0.0.1:8070/mcp/{pm|design|cae|elec|prog|sim|docs}`
  - 연결된 `KAgent`의 로컬 앱 도구가 `app.<앱이름>.<도구이름>` 형태로 해당 부서 스코프에 자동 등록됩니다.
- **KAgent 연동 API**: `GET /api/agents`, `POST /api/agents/heartbeat`, `GET /api/agents/{id}/commands` (SSE), `POST /api/agents/{id}/results`
- **Auto-Sync & 텔레메트리 API**: `GET /api/autosync`, `POST /api/autosync/config`, `POST /api/projects/{id}/autosync`, `GET /api/projects/{id}/kpi`, `GET /api/projects/{id}/audit`

## 크로스플랫폼 릴리스

`v*` 태그를 푸시하면 [release.yml](.github/workflows/release.yml)이 테스트 통과 후 Windows(amd64 `.zip`) · Linux(amd64/arm64 `.tar.gz`) · macOS(arm64/amd64 `.tar.gz`)용 `korchestra` + `kagent` 바이너리와 `SHA256SUMS.txt`를 GitHub Release에 자동 첨부합니다.

## 설계 및 타 앱 연동 문서

- [타 앱 배포·연동 규격서 (`Kreate`, `PanelCraft AI`, `KStruct`, `vPLC`/`FactoryBuilder`, `KYNEX`, `Kite-Writer`)](docs/APP_INTEGRATION_SPEC.md)
- [파일 복사 없는 실시간 다학제 공동작업 아키텍처](docs/SEAMLESS_ARCHITECTURE.md)
- [BangDB 스키마 및 네이티브 기능 설계](docs/BANGDB_SCHEMA.md)
- [MCP-Native 부서형 오케스트레이션 명세](docs/MCP_SPEC.md)

