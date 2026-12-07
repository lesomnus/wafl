# Controller와 Virtual Kubelet

controller는 Kubernetes의 App 선언과 실행 상태를 조정합니다. 플랫폼의 설치·로컬 개발은 [Kubernetes native 튜토리얼](kubernetes-native.md)을 따릅니다.

```mermaid
flowchart LR
  CLI[wafl app] --> RPC[Controller AppService]
  RPC --> API[Kubernetes App CRD]
  Ops[wafl runner / instance / reservation] --> Catalog[Controller 집계 API]
  Catalog --> R
  Operator[kubectl / bootstrap] --> API
  API --> C[WAFL controller]
  C --> D[Deployment / ReplicaSet]
  D --> P[논리 Pod]
  P --> S[Kubernetes scheduler]
  S --> V[runner별 Virtual Kubelet]
  V --> R[한 runner의 여러 WASM Instance]
  T[Pingora 기반 wafl proxy] --> R
  T -->|기동·관측 RPC| C
  C -->|경로 snapshot| T
```

controller는 App에서 Deployment를 생성하고 Secret을 불변 snapshot으로 변환합니다. Kubernetes scheduler가 가상 Node를 선택하고 ReplicaSet이 실행 개수를 유지합니다. Virtual Kubelet provider는 생성된 Instance RPC로 runner를 제어하고 readiness와 종료 상태를 Pod status로 보고합니다. 앱마다 Linux 컨테이너를 새로 띄우지 않습니다.

controller는 여러 replica로 실행할 수 있습니다. Kubernetes Lease 소유자만 배포·증감·회수를 조정하고 모든 replica가 App/Traffic RPC, Runner·Instance·Reservation 집계, 로그 중계, 프록시 경로 snapshot과 기동 요청을 처리합니다. 모든 replica는 App·Namespace·관리 Pod를 informer 캐시로 감시하고 `/proxy`를 캐시에서 답합니다. 캐시가 동기화되기 전에는 503을 반환합니다. leader는 관련 객체의 변경을 App 단위 workqueue로 받아 조정하고, 자동 증감 App은 1초마다 다시 평가합니다. API 변경은 resourceVersion으로 충돌을 확인합니다. 조정 leader가 바뀌어도 App·Deployment·관측 기록·실행 receipt는 Kubernetes에 남습니다.

| 구성요소 | 기본 주소 / 명령 |
| --- | --- |
| controller | `wafl serve controller`, `:8082`의 `/health`, `/proxy`, App/Traffic 및 Instance/Runner/Reservation RPC |
| node provider | `wafl serve node --node NAME --runner http://RUNNER:8081` |
| runner | `wafl serve runner`, 생성된 Instance/Runner/Reservation RPC |
| proxy | `wafl serve proxy`, HTTP/gRPC `:8080`, 일반 TCP `:10000`–`:10015`, readiness `:8084`, controller 전용 통계 `:8085`의 `/stats` |

프록시의 `--controller`에 controller API 주소를 지정합니다. App Service도 같은 프록시를 통하므로 내부·외부 호출이 같은 수신·drain 계약을 따릅니다. HTTP/gRPC와 일반 TCP 모두 준비된 WASM 소켓으로 직접 전달하며, 첫 요청도 프록시가 기동을 기다렸다가 직접 전달합니다. controller는 앱 데이터를 중계하지 않습니다. 자세한 설정은 [프록시 문서](proxy.md)에 있습니다.

가상 Node와 논리 Pod는 WAFL의 제한된 실행 계약입니다. 일반 kubelet의 Linux 컨테이너·exec·CSI·Pod별 CNI를 구현하지 않습니다. 상세 지원 범위와 장애 후 예약 회수는 [플랫폼 계약](kubernetes-native.md)에 있습니다.

클라이언트 계약과 Secret·번들 전달은 [controller API](controller-api.md)에 있습니다. Kubernetes credentials는 controller/node 서버와 별도 운영자 도구만 사용합니다. `AppService.Tail`은 runner의 스트림을 중계하며 클라이언트는 runner Pod IP나 Kubernetes port-forward를 알 필요가 없습니다.

같은 controller 주소의 `wafl runner list`, `wafl instance list`, `wafl reservation list`는 감독하는 runner들을 제한된 병렬 요청으로 조회합니다. 실패한 runner는 로그와 CLI stderr 경고에 남기고 정상 결과를 반환합니다. 이 조회는 leader 전용 작업이 아니며 별도 관측 DB나 controller 메모리 캐시를 요구하지 않습니다. 구체적인 세션 선택과 부분 결과 계약은 [집계 API](controller-api.md)를 참고하세요.

## 관측 기록

프록시가 등록한 관측(`TrafficService.Add`)은 시스템 namespace의 `Observer`(`observers.wafl.opt.td`, `v1alpha1`) 객체 하나로 저장합니다. 이름은 `wafl-traffic-<관측 UUID>`이고 CRD는 `bootstrap`이 App CRD와 함께 설치합니다([observers.json](../kubernetes/install/observers.json)). Observer는 생명주기만 담습니다. 요청 수·처리 시간 같은 부하는 API에 쓰지 않고 [부하 수집](#부하-수집)으로 leader 메모리에만 둡니다.

- `spec`: 관측 ID, 등록 session, tenant namespace, App(`uid`, 대기 요청이면 `name`), placement ID, 실행 Pod(`namespace`, `name`, `uid`), `activation`. 만든 뒤 바꿀 수 없습니다. 대기 요청에는 placement와 실행 Pod가 없습니다.
- `status`: `draining`, `closed`, `closedAt`(닫힌 시각, Unix ms). closed는 그 관측의 모든 요청·연결이 끝났다는 뜻입니다. API 서버는 생성 때 status를 버리므로 status가 없는 객체는 열린 관측입니다. `sequence`, `active`, `started`, `busyMs`, `dateSeen`은 이전 controller가 쓰던 필드로 CRD에 남아 있지만 쓰지 않습니다. 이전 controller가 쓴 `closed: true`이면서 `active`가 0이 아닌 기록은 한 판 동안 아직 닫히지 않은 것으로 읽고, `closedAt`이 없으면 `dateSeen`이나 생성 시각을 씁니다. 이 필드들은 다음 단계에서 없앱니다.
- 라벨: `wafl.opt.td/managed=true`, `wafl.opt.td/kind=traffic`, 실행 Pod UID(`wafl.opt.td/pod`), App UID(`wafl.opt.td/app`).
- ownerReference: 등록한 프록시 Pod. 프록시는 downward API로 받은 자기 Pod 이름과 UID(`WAFL_POD_NAME`, `WAFL_POD_UID`)를 등록 요청에 보내고, controller는 그 Pod가 시스템 namespace의 프록시 Pod이고 UID가 같은지 API에서 확인합니다. **Pod 정보가 없는 등록은 `failed_precondition`으로 거절합니다**(오류 메시지가 두 환경 변수를 알려 줍니다). owner가 없으면 프록시가 사라져도 닫을 근거가 없기 때문입니다. 프록시 Pod 객체가 지워지면 Kubernetes garbage collector가 그 Observer를 지웁니다. 수거 전이라도 실행 Pod 회수 판단(`drained`)은 owner Pod가 API에 없거나 UID가 다르면 그 관측을 닫힌 것으로 봅니다. 이는 heartbeat 만료가 아니라 Pod 객체 삭제라는 사실에 근거합니다. 이전에 owner 없이 등록된 Observer는 프록시의 종료 보고나 `wafl traffic close ID --withdrawn`으로만 닫히고, 열린 동안 그 App의 scale-down을 보류합니다.

native 플랫폼은 Traffic 관측을 쓰지 않으므로 이 요구와 무관합니다.

등록은 기록을 먼저 저장한 뒤 실행 Pod를 API에서 다시 읽습니다. 대기 요청의 등록 수는 제한하지 않습니다. 대기 요청 상한은 프록시가 `scaling.waiting`으로 지킵니다. 실행 Pod 회수 판단과 scale-down 확인은 informer 캐시가 아니라 API를 읽습니다. leader는 Observer를 informer로 캐시해 1초 증감 평가와 닫힌 기록 회수에 씁니다. 닫힌 기록은 재시도 응답을 위해 `closedAt`부터 10분 보존한 뒤 지웁니다.

### 닫힘

Observer의 closed는 leader가 씁니다. 근거는 둘이고 모두 소유 프록시가 답한 사실입니다.

- 소유 프록시의 `/stats`가 그 gate를 `closed: true, active: 0`으로 보이면 닫습니다.
- 생성된 지 5초가 지난 열린 관측이 소유 프록시의 성공한 응답 3번 연속에 나오지 않으면 그 프로세스가 더 이상 갖고 있지 않은 것입니다(Pod는 남고 컨테이너만 재시작한 경우 등). 프록시는 종료가 확인되지 않은 gate를 모두 메모리에 들고 있고 등록된 gate는 모두 `/stats`에 나오기 때문입니다. 실패한 읽기는 세지 않습니다. 기동 관측(`activation`)은 목록에 기동 gate를 싣는 프록시(`/stats`의 `version` 2 이상)에서만 이 규칙을 적용합니다.

등록 응답은 프록시의 RPC 제한 시간(2초) 안에서만 쓰이고 그 뒤에는 Get으로 다시 확인하므로, 닫힌 뒤 늦게 확인한 프록시는 closed를 보고 gate를 닫습니다. 프록시는 그 뒤 controller에 아무것도 보내지 않고, 끝난 gate를 `/stats`에 5초 동안 남겨 둡니다. 종료 중인 프록시도 프로세스가 끝날 때까지 `/stats`에 답합니다. `TrafficService.Report`는 이전 판 프록시를 위해 한 판 동안 남겨 둔 호환 경로입니다. API를 읽거나 쓰지 않고 응답하며, `closed`이고 활성 요청이 0인 마지막 보고만 GET 1번과 쓰기 1번으로 저장합니다. 그래서 정상 상태에서 관측 때문에 생기는 API 쓰기는 없습니다. 생명주기 전이(등록, draining, closed, 회수) 때만 씁니다.

운영자의 `TrafficService.Close`(`wafl traffic close ID --withdrawn`)는 소유 프록시 Pod가 API에 같은 UID로 남아 있으면(종료 중이어도) `failed_precondition`으로 거절합니다. 그 프록시는 실행이 경로에서 빠질 때까지 그 관측으로 수신을 계속하고, 끝나면 스스로 보이기 때문입니다. 멈춘 프록시는 Pod를 지워 풉니다. owner가 없는 이전 관측은 지금처럼 닫을 수 있습니다. 이 확인은 캐시가 아니라 API의 Pod를 읽습니다.

closed를 쓰는 것은 leader뿐이므로 leader가 비정상 종료하면 다음 leader가 Lease를 얻고(최대 15초) 프록시를 다시 읽을 때까지 약 20초 동안 이미 끝난 관측도 열린 채로 남습니다. 이 동안 실행 Pod 회수와 scale-down은 기다립니다. 어떤 경로도 이 지연을 닫힘으로 간주하지 않습니다. 정상 종료하는 leader는 Lease를 반납하므로 다음 leader가 2초 안에 이어받습니다.

### 부하 수집

leader는 1초마다 프록시의 [`GET /stats`](proxy.md#통계)를 Pod IP와 `control` 컨테이너 포트(없으면 8085)로 직접 읽습니다. 대상은 닫히지 않은 Observer를 소유한 프록시 Pod 전부(ready 여부와 무관, 종료 중인 프록시도 열린 연결을 들고 있음)와 ready인 프록시 Pod입니다. 요청은 동시에 보내고 1초 안에 끝나지 않으면 실패로 봅니다. 값은 API에 쓰지 않고 leader 메모리에만 둡니다.

- 시계열 키는 (프록시 Pod UID, `/stats`의 `session`, 관측 ID)입니다. 증가량은 같은 키 안에서만 더합니다. 한 session을 처음 읽은 값은 기준점일 뿐이고, 이미 읽던 session에 새로 나타난 gate는 0부터 셉니다. session이 바뀌면(프록시 재시작) 이전 시계열을 버리고 새 기준점에서 시작하므로 카운터 리셋이 음수나 급등으로 계산되지 않습니다. 두 번 읽는 사이의 `busyMs`는 마지막으로 읽은 동시성으로 이어 계산하고 증감 평가에 넘긴 값보다 줄지 않습니다.
- 증감 평가는 Observer의 생명주기에 소유 프록시에서 읽은 카운터를 더해 씁니다. 이 관측의 신선도는 소유 프록시를 마지막으로 읽는 데 성공한 시각입니다. 그래서 App의 열린 관측을 소유한 프록시 중 하나라도 5초 넘게 읽지 못하면 그 App의 scale-down을 보류합니다. scale-up은 읽은 값만으로 합니다. owner가 없는 열린 Observer는 읽을 곳이 없으므로 scale-down을 보류합니다(기동 관측이면 활성 1로 셉니다).
- cold-start 대기 관측의 부하는 기동 gate의 카운터가 아니라 `apps[].waiting`으로 셉니다(`version` 2 프록시는 기동 gate도 `observers`에 싣지만 닫힘 판단에만 씁니다). 신선도는 소유 프록시를 따르고, `active`는 소유 프록시가 `apps[].waiting`으로 알린 그 App의 대기 요청 수(최소 1)입니다. 한 프록시가 같은 App의 열린 대기 관측을 여럿 가지면 각자 1을 유지하고 알린 수가 관측 수보다 많을 때만 그 차이를 첫 관측에 더하므로, 합계는 알린 수와 관측 수 중 큰 값입니다. 소유 프록시를 아직 읽지 못했으면 1을 씁니다.
- leader가 된 뒤 5초 동안은 scale-down을 하지 않습니다. scale-down 결정은 API에서 Observer를 다시 읽어 같은 방식으로 확인합니다.
- `target`, `upMs`/`downMs`/`idleMs`의 의미는 그대로입니다.
- 계속 실패하는 대상은 30초에 한 번 로그로 남깁니다. 열린 관측을 소유한 대상은 scale-down을 막고 있으므로 error입니다.

NetworkPolicy가 있는 설치는 controller Pod에서 프록시 Pod의 `control` 포트(8085)로 가는 연결을 허용해야 합니다([예시](proxy.md#통계)). 막혀 있으면 그 프록시의 관측은 닫히지 않으므로 실행이 회수되지 않고 App이 줄어들지 않습니다(이전 판 프록시는 마지막 Report로 닫힙니다).

### 메트릭

controller의 `:8082/metrics`는 leader가 읽은 부하를 Prometheus text 형식으로 내보냅니다. leader가 아닌 replica는 빈 응답을 줍니다. 값은 leader 메모리에 있으므로 leader가 바뀌면 카운터가 0부터 다시 시작합니다(Prometheus의 카운터 리셋으로 처리됩니다). 최근 5초 안에 읽은 프록시의 값만 합칩니다.

| 이름 | 종류 | 라벨 | 의미 |
| --- | --- | --- | --- |
| `wafl_app_active` | gauge | `namespace`, `app` | 프록시가 그 App으로 전달 중인 요청·연결 수 |
| `wafl_app_waiting` | gauge | `namespace`, `app` | 프록시가 붙잡고 있는 cold-start 대기 요청 수 |
| `wafl_app_started_total` | counter | `namespace`, `app` | 전달을 시작한 요청·연결 수 |
| `wafl_app_busy_seconds_total` | counter | `namespace`, `app` | `wafl_app_active`의 시간 적분(초) |
| `wafl_proxy_stats_up` | gauge | `pod` | 그 프록시 `/stats`의 마지막 읽기 성공 여부 |

### 업그레이드 순서

이 판은 Observer CRD를 도입한 판(이전 판)에서만 올릴 수 있습니다. 그보다 오래된 판에서는 이전 판을 거쳐 올립니다.

이전 판이 drain fence를 위해 함께 쓰던 `wafl-traffic-*` ConfigMap은 읽지 않습니다. 새 controller는 leader가 될 때 라벨 `wafl.opt.td/kind=traffic`인 ConfigMap을 한 번 나열해 모두 지웁니다. 같은 이름의 Observer가 없고 마지막 상태가 활성 0인 closed가 아니던 ConfigMap은 이전 판보다 오래된 controller가 남긴 열린 관측일 수 있으므로 경고 로그를 남깁니다. 이 작업은 멱등이고 실패하면 다음 leader 획득 때 다시 합니다.

- 롤링 업데이트 동안 이전 controller가 leader여도 이전 판 프록시의 마지막 Report가 closed를 저장하므로 실행 Pod 회수는 멈추지 않습니다. 이전 replica가 그 사이 다시 쓴 ConfigMap은 owner인 프록시 Pod가 지워질 때 수거되거나 다음 leader 획득 때 지워집니다.
- 이전 판 프록시는 그대로 동작합니다. `/stats`에 기동 gate를 싣지 않으므로 기동 관측은 그 프록시의 마지막 Report로 닫힙니다.
- Report를 보내지 않는 프록시는 이 판의 controller가 있어야 합니다. controller를 먼저 올립니다. 이전 판 controller는 `/stats`의 끝난 gate로 관측을 닫지 않으므로, 실행 관측은 gate가 목록에서 빠진 뒤 "응답 3번 연속에 없음" 규칙으로 늦게 닫히고 기동 관측은 닫히지 않습니다.
- 프록시 컨테이너에 `WAFL_POD_NAME`(`metadata.name`), `WAFL_POD_UID`(`metadata.uid`) downward API 환경 변수가 있어야 합니다. 없으면 모든 등록이 거절되어 요청을 전달하지 못합니다. 설치 매니페스트에는 이미 있습니다.
- RBAC는 이전 판과 같습니다. ConfigMap 권한은 이전 기록을 지우는 데 쓰고 다음 단계에서 줄입니다.
