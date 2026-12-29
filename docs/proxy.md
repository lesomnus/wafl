# Pingora 프록시

`wafl serve proxy`는 Pingora 0.9.1을 Rust 라이브러리로 사용하는 WAFL 데이터 평면입니다. controller는 App 배치와 기동을 담당하고, 프록시는 HTTP/gRPC 요청과 일반 TCP 연결을 받아 runner의 WASM 소켓에 직접 연결합니다. 첫 요청도 이 경로를 사용합니다.

```text
클라이언트 → wafl proxy → runner Pod IP:배정 포트 → WASM
                 ↕
             controller API
```

## 실행

Kubernetes의 `wafl-kube bootstrap install` 또는 `bootstrap dev`는 프록시까지 설치합니다. 모든 역할은 같은 `ghcr.io/lesomnus/wafl` 이미지를 사용합니다. 별도 Traefik 이미지나 플러그인은 필요하지 않습니다.

```sh
wafl serve proxy --controller http://127.0.0.1:8082 \
  --listen 0.0.0.0:8080 --health 127.0.0.1:8084 --control 0.0.0.0:8085
```

controller API와 runner의 배정 소켓에 접근할 수 있어야 합니다. 프록시는 Kubernetes API나 kubeconfig를 사용하지 않습니다. 기본 TCP 공개 포트는 10000–10015이며 `--tcp-ip`로 바인딩 주소를 고릅니다. HTTP/gRPC만 필요하면 `--http-only`를 지정합니다.

- `--control`: controller 전용 [통계](#통계) 주소, 기본 `0.0.0.0:8085`. App 트래픽·TLS·readiness·TCP 공개 포트와 다른 포트여야 합니다.
- `--threads`: HTTP/TCP 서비스 각각의 worker 수, 기본 2.
- `--capacity`: 대기 중이거나 처리 중인 HTTP 요청·TCP 연결 합계 상한, 기본 1024.
- `--drain-seconds`: 정상 종료 때 기존 스트림을 기다리는 시간, 기본 30초.
- `--pod-name`, `--pod-uid`(환경 변수 `WAFL_POD_NAME`, `WAFL_POD_UID`): Kubernetes에서 이 프록시의 Pod 이름과 UID. 설치 매니페스트가 downward API로 넣습니다. Kubernetes controller는 이 Pod를 관측 기록의 owner로 두어, Pod 객체가 지워질 때 그 관측이 잡고 있던 실행을 회수합니다. 둘 다 지정하거나 둘 다 생략합니다. Kubernetes controller는 둘이 없는 관측 등록을 `failed_precondition`으로 거절하므로 Kubernetes에서는 반드시 지정합니다([관측 기록](controller.md#관측-기록)).
- `--tls-listen`, `--tls-cert`, `--tls-key`: 선택적인 HTTPS/gRPC TLS 리스너. HTTP/2 ALPN을 지원합니다. 인증서 발급·갱신은 cert-manager 등 외부 도구로 관리하고 프록시를 rolling update합니다.

TLS를 종료하는 기존 ingress 뒤에 배치할 수도 있습니다. 일반 TCP의 라우팅 키는 수신 포트이며 payload를 HTTP나 TLS로 해석하지 않습니다. 앱의 서버 선행 응답과 TLS passthrough가 가능합니다. UDP는 아직 지원하지 않습니다.

## 기동과 전달

1. 프록시는 controller의 `GET /proxy`에서 `Routing` protobuf JSON 전체 snapshot을 250ms 간격으로 받습니다. App ID, tenant, hostname/port, 후보 placement와 endpoint만 포함합니다. 환경 변수·Secret·번들은 포함하지 않습니다.
2. HTTP는 Host/`:authority`, 일반 TCP는 수신 포트로 App을 고릅니다. 준비된 실행이 있으면 placement의 `TrafficService.Add` 등록을 확인하고 직접 전달합니다. 정상 경로의 각 요청마다 controller RPC를 호출하지 않습니다.
3. 실행이 없으면 대기 요청을 프록시 메모리의 App별 대기열에 둡니다. 대기열이 비어 있을 때 들어온 첫 요청만 App을 지정한 `TrafficService.Add`로 대기 관측을 하나 등록하고, 이후 요청은 그 관측을 함께 씁니다. 등록이 저장된 뒤 `AppService.Wake`를 호출합니다. Wake는 0→1 기동 요청을 중복 방지하며 고정 0개 App은 기동하지 않습니다. Wake가 시간 초과·연결 오류·5xx로 실패하면 요청을 유지한 채 약 1초 간격으로 다시 호출하고, `waitMs`까지 실행이 준비되지 않으면 504로 끝냅니다. App 없음·중단 같은 확정적 거절(400/401/403/404)은 바로 503으로 끝냅니다. 요청 본문과 TCP 데이터는 프록시에 남습니다.
4. 준비된 endpoint가 snapshot에 나타나면 placement 관측을 등록한 뒤 전달합니다. 대기 관측은 마지막 대기 요청이 끝날 때(전달, 취소, 시간 초과) 종료합니다. 그 뒤에 들어온 cold-start 요청은 새 대기 관측을 등록합니다. 기다리는 동안 App ID가 바뀌면 새 App에 요청을 넘기지 않습니다.

`scaling.waiting`은 프록시 replica마다 이 App에 대해 붙잡아 두는 대기 요청 상한이고(앱 전체 합계가 아님), 넘는 요청은 HTTP 429/gRPC RESOURCE_EXHAUSTED로 거절합니다. `scaling.waitMs`는 대기 시간입니다. 프록시 capacity도 별도로 적용됩니다. gRPC deadline과 HTTP/2 stream 취소는 준비 대기에 적용합니다. 일반 TCP의 FIN은 송신 반쪽 종료일 수 있으므로 요청 취소로 간주하지 않습니다. 대기 중 데이터를 모두 메모리에 읽어 두지 않으며, TCP 양방향 전달은 반닫힘을 보존합니다.

### 로비

`scaling.lobby`를 켠 App에 브라우저의 페이지 탐색 요청(`GET`, `Sec-Fetch-Mode: navigate`, `Sec-Fetch-Dest: document`)이 오면 1초까지만 기존처럼 기다립니다. 그 안에 준비되지 않으면 기동 단계를 보여 주는 HTML을 `503`, `Cache-Control: no-store`, `Retry-After: 1`로 답하고, 페이지는 준비되면 스스로 새로고침합니다. 그 밖의 요청과 실패(429 등)는 달라지지 않습니다.

페이지가 쓰는 다음 두 경로는 `scaling.lobby`를 켠 App에서만 프록시가 답합니다. 끈 App에서는 다른 경로처럼 앱으로 전달합니다.

- `GET /.well-known/wafl/lobby/ready`: 위의 기동 대기를 그대로 거쳐, 준비되면 `204`를 답합니다. 실패는 일반 요청과 같습니다(`waitMs`를 넘기면 504).
- `GET /.well-known/wafl/lobby/stage`: 현재 snapshot의 단계를 `{"stage":"preparing","ready":false}`로 즉시 답합니다. 기동을 요청하지 않습니다.

브라우저는 HTTPS나 localhost에서만 `Sec-Fetch-*`를 보냅니다. 이 헤더가 없는 일반 HTTP 요청은 `Upgrade-Insecure-Requests: 1`이고 `Accept`에 `text/html`이 있으면 탐색 요청으로 봅니다.

### 연결 재사용

HTTP/1 keep-alive와 HTTP/2 연결 풀을 사용합니다. 풀이 다른 실행 세대로 넘어가지 않도록 관측 gate별로 분리합니다. HTTP/gRPC와 TCP 모두 전달을 시작한 데이터를 다른 실행에 재전송하지 않습니다.

## 통계

`--control` 주소의 `GET /stats`는 이 프로세스가 가진 관측 gate의 누적 카운터를 JSON으로 반환합니다. 프로세스 메모리에서 바로 답하며 controller나 Kubernetes API를 호출하지 않습니다. App 수신 리스너(`--listen`, `--tls-listen`, TCP 포트)와 readiness 주소에서는 제공하지 않습니다. 이 리스너는 종료가 시작돼도 닫지 않고 프로세스가 끝날 때까지 답합니다. leader는 drain이 끝난 gate를 여기서 읽고 관측을 닫습니다.

```json
{
  "session": "6f1c0a2e-3d4b-4c5d-8e9f-0a1b2c3d4e5f",
  "observers": [
    {
      "id": "AZQx...DQ==",
      "placement": {"id": "AZQx...Cw=="},
      "tenant": "demo",
      "app": {"id": "AZQx...Cg=="},
      "active": 1,
      "started": "4",
      "busyMs": "717885",
      "closed": false
    },
    {
      "id": "AZQx...DQ==",
      "tenant": "demo",
      "app": {"id": "AZQx...Cg=="},
      "active": 1,
      "started": "1",
      "busyMs": "1520",
      "closed": false
    }
  ],
  "apps": [
    {"tenant": "demo", "app": {"id": "AZQx...Cg=="}, "waiting": 2}
  ]
}
```

- `session`: 프록시 프로세스마다 새로 만드는 UUID입니다. 재시작하면 바뀌고 모든 카운터가 0부터 다시 시작합니다. 소비자는 (`session`, observer `id`)를 시계열 키로 쓰고, 증가량은 같은 키 안에서만 계산합니다. 관측 등록(`TrafficService.Add`)의 `session`은 지금처럼 gate마다 따로 만들며 이 값과 다릅니다.
- `observers`: 등록을 마친 gate입니다. 실행별 gate에는 `placement`가 있고, App의 cold-start 대기 요청이 함께 쓰는 기동 gate에는 없습니다. `id`는 `TrafficService.Add`의 Traffic ID, `placement.id`·`app.id`는 base64 ID, `tenant`는 라우팅의 tenant입니다. `active`는 지금 전달 중인 요청·연결 수(기동 gate는 대기 요청이 있는 동안 1), `started`는 시작한 수, `busyMs`는 읽는 시점까지 `active`를 적분한 값입니다. 64비트 값은 문자열입니다. `closed`이고 `active`가 0인 gate는 끝난 것이며 다시 열리지 않습니다. 끝난 gate는 5초 동안 목록에 남은 뒤 빠지고, 그때 관측 gate 상한(4096개)에서도 빠집니다. controller의 확인을 기다리지 않습니다.
- `apps`: App별 cold-start 대기 **요청** 수입니다(기동 gate 수가 아님). 대기 요청이 없는 App은 나오지 않습니다.

응답에는 ID와 카운터만 있고 App manifest·환경 변수·Secret은 없습니다. 다만 App별 부하가 드러나므로 controller만 접근하게 합니다. 설치 매니페스트는 proxy 컨테이너에 `control` 포트(8085)를 열기만 하고 Service로 공개하지 않습니다. NetworkPolicy를 지원하는 CNI에서는 다음처럼 제한할 수 있습니다. Pod을 고르는 정책은 나열하지 않은 수신을 모두 막으므로 App 포트와 readiness 포트도 함께 허용합니다. TLS 리스너를 쓰면 그 포트도 추가합니다.

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: wafl-proxy
  namespace: wafl-system
spec:
  podSelector:
    matchLabels: {app.kubernetes.io/part-of: wafl, app.kubernetes.io/component: proxy}
  policyTypes: [Ingress]
  ingress:
    - ports: [{port: web}, {port: health}, {port: 10000, endPort: 10015}]
    - from:
        - podSelector:
            matchLabels: {app.kubernetes.io/part-of: wafl, app.kubernetes.io/component: controller}
      ports: [{port: control}]
```

leader controller가 이 응답을 1초마다 읽어 증감을 평가합니다([부하 수집](controller.md#부하-수집)). 프록시는 등록 뒤 controller에 아무것도 보내지 않습니다. 그래서 controller에서 이 포트로 가는 연결이 막히면 이 프록시의 관측은 닫히지 않고, 그 실행은 회수되지 않으며 App은 줄어들지 않습니다. 읽은 부하는 controller의 [`/metrics`](controller.md#메트릭)로 볼 수 있습니다.

## 종료와 장애

경로 snapshot에서 빠진 실행의 gate는 프록시가 스스로 닫아 신규 수신을 차단하고, 기존 스트림이 끝나면 `/stats`에 `closed=true, active=0`으로 나옵니다. leader controller가 이를 읽고 관측을 닫으며 controller/provider는 그 뒤 예약을 회수합니다([닫힘](controller.md#닫힘)).

프록시는 등록이 끝난 관측을 다시 묻지 않으므로 운영자가 관측을 닫아도 스트림이 끝날 때까지 알지 못합니다. 그래서 controller는 소유 프록시 Pod가 남아 있는 관측의 `wafl traffic close ID --withdrawn`을 거절합니다. 멈춘 프록시의 실행을 풀려면 그 프록시 Pod를 지웁니다. Pod 객체가 지워지면 그 Pod가 소유한 관측은 닫힌 것으로 보고 수거됩니다.

snapshot을 5초 이상 갱신하지 못하면 신규 요청·연결을 거절합니다. 이미 전달 중인 스트림은 계속 처리합니다. readiness 주소도 이때 503을 반환합니다. 정상 종료는 신규 수신을 차단하고 기존 작업을 기다립니다. `--drain-seconds`가 지나면 남은 HTTP/gRPC 스트림과 TCP 연결을 종료합니다. 그 뒤 프로세스는 4초 더 남아 `/stats`로 끝난 gate를 보여 줍니다. Pod의 `terminationGracePeriodSeconds`는 `--drain-seconds`보다 5초 이상 길게 설정합니다. 강제 종료로 gate가 끝난 것을 보이지 못하면 프록시 Pod 객체 삭제가 회수 근거가 됩니다. heartbeat 만료를 포트 재사용 증거로 사용하지 않습니다. 프록시 Pod 객체가 지워지면 그 Pod가 소유한 관측 기록도 지워지고 실행 회수가 진행됩니다. 같은 Pod 안에서 컨테이너만 재시작하면 Pod 객체가 남습니다. 이전 프로세스의 관측은 새 프로세스의 `/stats`에 나오지 않으므로 leader가 닫습니다([닫힘](controller.md#닫힘)). 관측 기록 형식은 [controller 문서](controller.md#관측-기록)에 있습니다.

프록시를 여러 replica로 배포할 수 있습니다. 각 replica는 자기 연결과 관측 gate를 소유하며 controller는 관측을 합산합니다. 열린 TCP 연결을 다른 프록시로 이동하지는 않습니다.
