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

프록시가 등록한 관측(`TrafficService.Add`)은 시스템 namespace의 `Observer`(`observers.wafl.opt.td`, `v1alpha1`) 객체 하나로 저장합니다. 이름은 `wafl-traffic-<관측 UUID>`이고 CRD는 `bootstrap`이 App CRD와 함께 설치합니다([observers.json](../kubernetes/install/observers.json)).

- `spec`: 관측 ID, 등록 session, tenant namespace, App(`uid`, 대기 요청이면 `name`), placement ID, 실행 Pod(`namespace`, `name`, `uid`), `activation`. 만든 뒤 바꿀 수 없습니다. 대기 요청에는 placement와 실행 Pod가 없습니다.
- `status`: `draining`, `closed`. `sequence`, `active`, `started`, `busyMs`, `dateSeen`은 과도기 필드입니다. 프록시 Pod가 소유한 Observer에서는 생명주기 전이(draining, closed, 활성 0인 closed) 때 함께 쓴 값이고 그 사이에는 갱신하지 않습니다. 그래서 `TrafficService.Get/List`가 돌려주는 이 Observer의 카운터도 갱신되지 않은 값입니다. 소유자가 없는 Observer와 이전 형식 기록은 지금처럼 `Report`마다 갱신합니다. 이 필드와 `Report`는 다음 단계에서 없앱니다. API 서버는 생성 때 status를 버리므로 status가 없는 객체는 등록 직후 상태(대기 요청이면 `active=started=1`)로 읽습니다.
- 라벨: `wafl.opt.td/managed=true`, `wafl.opt.td/kind=traffic`, 실행 Pod UID(`wafl.opt.td/pod`), App UID(`wafl.opt.td/app`).
- ownerReference: 등록한 프록시 Pod. 프록시는 downward API로 받은 자기 Pod 이름과 UID를 등록 요청에 보내고, controller는 그 Pod가 시스템 namespace의 프록시 Pod이고 UID가 같은지 API에서 확인합니다. 프록시 Pod 객체가 지워지면 Kubernetes garbage collector가 그 Observer를 지웁니다. 수거 전이라도 실행 Pod 회수 판단(`drained`)은 owner Pod가 API에 없거나 UID가 다르면 그 관측을 닫힌 것으로 봅니다. 이는 heartbeat 만료가 아니라 Pod 객체 삭제라는 사실에 근거합니다. Pod 정보를 보내지 않는 이전 프록시의 등록은 owner 없이 받으며, 그 관측은 지금처럼 프록시의 종료 보고나 `wafl traffic close ID --withdrawn`으로만 닫힙니다.

등록은 이전처럼 기록을 먼저 저장한 뒤 실행 Pod를 API에서 다시 읽습니다. 실행 Pod 회수 판단과 scale-down 확인은 informer 캐시가 아니라 API를 읽습니다. leader는 Observer를 informer로 캐시해 1초 증감 평가와 닫힌 기록 회수에 씁니다. 닫히고 활성 요청이 0인 기록은 재시도 응답을 위해 10분 보존한 뒤 지웁니다.

### 부하 수집

leader는 1초마다 프록시의 [`GET /stats`](proxy.md#통계)를 Pod IP와 `control` 컨테이너 포트(없으면 8085)로 직접 읽습니다. 대상은 최종 closed가 아닌 Observer를 소유한 프록시 Pod 전부(ready 여부와 무관, 종료 중인 프록시도 열린 연결을 들고 있음)와 ready인 프록시 Pod입니다. 요청은 동시에 보내고 1초 안에 끝나지 않으면 실패로 봅니다. 값은 API에 쓰지 않고 leader 메모리에만 둡니다.

- 시계열 키는 (프록시 Pod UID, `/stats`의 `session`, 관측 ID)입니다. 증가량은 같은 키 안에서만 더합니다. 한 session을 처음 읽은 값은 기준점일 뿐이고, 이미 읽던 session에 새로 나타난 gate는 0부터 셉니다. session이 바뀌면(프록시 재시작) 이전 시계열을 버리고 새 기준점에서 시작하므로 카운터 리셋이 음수나 급등으로 계산되지 않습니다. 두 번 읽는 사이의 `busyMs`는 마지막으로 읽은 동시성으로 이어 계산하고 증감 평가에 넘긴 값보다 줄지 않습니다.
- 증감 평가는 소유자가 있는 Observer의 생명주기(Observer)에 그 소유 프록시에서 읽은 카운터를 덮어 씁니다. 이 관측의 신선도는 소유 프록시를 마지막으로 읽는 데 성공한 시각입니다. 그래서 App의 열린 관측을 소유한 프록시 중 하나라도 5초 넘게 읽지 못하면 그 App의 scale-down을 보류합니다. scale-up은 읽은 값만으로 합니다. 소유자가 없는 Observer와 이전 형식 기록은 지금처럼 `Report`가 저장한 카운터로 평가합니다. cold-start 대기 관측은 `/stats`의 `observers`에 없으므로 신선도만 소유 프록시를 따르고, `active`는 소유 프록시가 `apps[].waiting`으로 알린 그 App의 대기 요청 수(최소 1)입니다. 한 프록시가 같은 App의 열린 대기 관측을 여럿 가지면(요청마다 등록하는 이전 프록시) 각자 1을 유지하고 알린 수가 관측 수보다 많을 때만 그 차이를 첫 관측에 더하므로, 합계는 알린 수와 관측 수 중 큰 값입니다. 소유 프록시를 아직 읽지 못했으면 저장된 `active=1`을 씁니다.
- leader가 된 뒤 5초 동안은 scale-down을 하지 않습니다. scale-down 결정은 지금처럼 API에서 관측 기록을 다시 읽어 같은 방식으로 확인합니다.
- `target`, `upMs`/`downMs`/`idleMs`의 의미는 그대로입니다.
- 계속 실패하는 대상은 30초에 한 번 로그로 남깁니다. 열린 관측을 소유한 대상은 scale-down을 막고 있으므로 error입니다. controller는 메트릭을 내보내지 않으므로 실패 수 메트릭은 없습니다.

프록시는 종료가 확인되지 않은 gate를 모두 메모리에 들고 있고 등록된 gate는 모두 `/stats`에 나옵니다. 따라서 소유 프록시의 성공한 응답 3번 연속에 나오지 않는, 생성된 지 5초가 지난 열린 실행 관측은 그 프로세스가 더 이상 갖고 있지 않은 것입니다(Pod는 남고 컨테이너만 재시작한 경우 등). leader는 이런 관측을 `closed: true, active: 0`으로 닫고 이전 형식 표시도 같이 맞춥니다. heartbeat 만료가 아니라 프록시가 답한 사실에 근거하며, 실패한 읽기는 세지 않습니다. 등록 응답은 프록시의 RPC 제한 시간(2초) 안에서만 쓰이고 그 뒤에는 Get으로 다시 확인하므로, 닫힌 뒤 늦게 확인한 프록시는 closed를 보고 gate를 닫습니다. cold-start 대기 관측은 이 규칙에서 제외합니다.

NetworkPolicy가 있는 설치는 controller Pod에서 프록시 Pod의 `control` 포트(8085)로 가는 연결을 허용해야 합니다([예시](proxy.md#통계)). 막혀 있으면 프록시가 소유한 열린 관측이 있는 App은 줄어들지 않습니다.

### 이전 형식 표시와 업그레이드 순서

이전 controller와 wafl-node는 `wafl-traffic-*` ConfigMap만 읽습니다. 버전이 섞인 동안 drain fence를 지키기 위해 controller는 등록, draining, closed **전이 때만** 같은 이름·라벨·owner로 이전 형식의 ConfigMap도 씁니다. 카운터는 갱신하지 않고, closed는 `closed: true, active: 0`으로 씁니다. `Report`는 전이를 일으킬 때만 이 ConfigMap을 씁니다.

새 reader(`drained`, 기록 회수, 대기 요청 한도, 증감 평가, `TrafficService.Get/List`)는 Observer와 ConfigMap을 함께 읽습니다. 같은 이름의 두 기록은 하나로 합치며, 더 늦은 `sequence`의 카운터를 쓰고 closed·draining은 어느 쪽이든 기록된 것을 따릅니다. Observer가 없는 ConfigMap은 이전 controller가 쓴 기록으로 보고 이전 방식대로 읽고 갱신합니다.

새 프록시가 보내는 Pod 필드는 이전 controller가 모르는 필드라 요청을 해석할 때 버려지고, 등록은 owner 없이 저장됩니다. 프록시 Pod를 확인하지 못한 controller가 `invalid_argument`로 거절하면(예: 프록시 Pod 라벨이 다른 설치) 프록시는 같은 등록을 Pod 필드 없이 한 번 다시 보내 owner 없는 관측으로 등록합니다. 이 판단은 gate마다 새로 하므로 모든 controller가 확인할 수 있게 되면 다음 gate부터 owner가 붙습니다.

그래서 controller, wafl-node, 프록시를 어떤 순서로 올려도 열린 관측이 있는 실행 Pod를 회수하지 않습니다. 단, 새 controller를 올리기 전에 Observer CRD와 아래 RBAC를 먼저 적용해야 합니다. CRD가 없으면 등록이 실패하고 leader의 캐시가 동기화되지 않습니다. 이전 형식 표시는 다음 단계에서 제거합니다.

| 대상 | 필요한 설치 변경 |
| --- | --- |
| CRD | `observers.wafl.opt.td` |
| `wafl-controller` ClusterRole | `wafl.opt.td`의 `observers`, `observers/status`: get, list, watch, create, update, patch, delete |
| `wafl-node` ClusterRole | `wafl.opt.td`의 `observers`: get, list, watch |
| 프록시 컨테이너 | `WAFL_POD_NAME`(`metadata.name`), `WAFL_POD_UID`(`metadata.uid`) downward API 환경 변수 |
