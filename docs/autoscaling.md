# 첫 요청 기동과 부하 증감

[일반 TCP App](tcp.md)도 같은 증감 정책을 사용합니다. TCP의 `target`·`active`·`started`·`busyMs`는 요청 대신 연결 동시성·연결 시작·누적 연결 시간이며, 조용한 열린 연결도 활성입니다. 아래 HTTP 응답 코드는 HTTP/gRPC에 해당합니다.

먼저 [Kubernetes native 튜토리얼](kubernetes-native.md)로 플랫폼을 설치합니다. 로컬 전체 플랫폼은 `wafl-kube bootstrap dev`, 기존 클러스터는 `wafl-kube bootstrap install`을 사용합니다.

```yaml
alias: hello
domain: hello.localhost
manifest:
  bundle:
    url: file:./hello.tar.gz
  env:
    GREETING: Hello
readiness:
  http: /
scaling:
  min: 0
  max: 4
  target: 8
  upMs: 1000
  downMs: 10000
  idleMs: 60000
  waiting: 128
  waitMs: 30000
  lobby: true
```

```sh
wafl app add app.yaml
kubectl get apps.wafl.opt.td,pods
curl -H 'Host: hello.localhost' http://127.0.0.1:8080/
```

`min: 0`이면 요청 전에는 실행을 만들지 않습니다. Pingora 프록시는 App마다 대기 기록을 하나만 등록하고(같은 App의 다른 대기 요청은 프록시 메모리에서 함께 기다림) controller의 `AppService.Wake`를 호출합니다. controller는 Deployment replicas를 0에서 1로 바꾸며 동시에 여러 요청이 들어와도 resourceVersion 조건으로 기동을 합칩니다. 프록시가 요청을 유지하다가 준비된 실행에 직접 연결합니다. 이후 증가는 부하 조정 주기를 따릅니다.

| 필드 | 의미 |
| --- | --- |
| min / max | 최소·최대 실행 수 |
| target | 실행당 목표 요청 동시성 |
| upMs / downMs | 한 단계 증감 사이의 최소 간격 |
| idleMs | 새 요청이나 활성 요청 없이 0개까지 줄이기 전 대기 시간 |
| waiting | 프록시 replica마다 이 App에 대해 붙잡아 두는 cold-start 대기 요청 상한. 앱 전체 합계가 아님 |
| waitMs | 실행 준비를 기다리는 요청의 최대 시간 |
| lobby | `true`면 브라우저의 페이지 탐색에 기다리는 동안 [로비 페이지](#로비-페이지)를 보여 줌. 기본은 꺼짐 |

WAFL proxy는 실행별 gate에서 활성 요청·시작 횟수·누적 요청 시간을 집계하고, leader controller가 1초마다 이를 읽어 메모리에서 부하를 계산합니다([부하 수집](controller.md#부하-수집)). controller는 동시성과 구간 평균 부하를 사용하며 한 번에 replica 하나씩 변경합니다. Kubernetes scheduler가 실제 runner를 선택합니다. runner 자체 Pod 개수는 이 정책이 늘리지 않습니다. 운영자는 runner Deployment를 별도로 확장합니다.

gRPC는 `manifest.protocol: h2c`와 필요한 경우 `readiness.grpc`를 지정합니다. 스트림은 닫힐 때까지 활성 요청입니다. `grpc-timeout`과 HTTP/2 클라이언트 취소도 첫 요청 대기에 적용합니다. 대기 한도 초과는 HTTP 429/gRPC RESOURCE_EXHAUSTED, 기동 제한은 HTTP 504/gRPC DEADLINE_EXCEEDED입니다. 전달을 시작한 앱 요청을 자동 재전송하지 않습니다.

축소·rolling update·삭제 모두 gateway가 새 요청을 막고 기존 연결이 끝났음을 보고한 뒤 포트를 회수합니다. 유예 시간이 끝나면 WASM 실행은 종료하지만 주소 예약은 관측 확인까지 유지합니다. leader가 gateway의 `/stats`를 읽지 못하면 자동 축소/회수는 보수적으로 멈춥니다. 멈춘 gateway는 그 프록시 Pod를 지우면 회수가 진행됩니다. `wafl traffic list`로 남은 관측을 볼 수 있습니다.

## 로비 페이지

`scaling.lobby: true`이면 준비된 실행이 없을 때 브라우저로 연 페이지에 빈 화면 대신 기동 단계를 보여 주고, 준비되면 페이지가 스스로 새로고침합니다.

- `GET`이고 `Sec-Fetch-Mode: navigate`, `Sec-Fetch-Dest: document`인 HTTP 요청만 해당합니다. 일반 HTTP처럼 브라우저가 `Sec-Fetch-*`를 보내지 않는 경우에는 `Upgrade-Insecure-Requests: 1`이고 `Accept`에 `text/html`이 있는 요청입니다. API 호출, `fetch`, gRPC, POST는 지금처럼 기다립니다. TCP App에서는 효과가 없습니다.
- 1초까지는 다른 요청처럼 기다리고, 그 안에 준비되면 로비 없이 전달합니다. 1초가 지나면 로비를 `503`, `Cache-Control: no-store`, `Retry-After: 1`로 응답합니다.
- 그 밖의 요청과 실패(429 등)는 달라지지 않습니다.

로비는 같은 host의 예약 경로 두 개를 씁니다. `lobby`를 켠 App에서만 proxy가 답하고, 끈 App에서는 앱으로 전달합니다.

| 경로 | 동작 |
| --- | --- |
| `GET /.well-known/wafl/lobby/ready` | 실행이 준비될 때까지 기다려 `204`, `waitMs`를 넘기면 `504` |
| `GET /.well-known/wafl/lobby/stage` | 현재 단계를 `{"stage":"preparing","ready":false}`로 즉시 응답. 기동을 요청하지 않음 |

단계는 controller가 App의 Pod 중 가장 진행된 것으로 정합니다. 정상으로 더 진행된 Pod가 있으면 실패한 Pod는 가려집니다.

| stage | 의미 |
| --- | --- |
| `waking` | Pod가 아직 없음 |
| `scheduling` | Pod가 runner에 배정되지 않았거나 준비를 시작하기 전 |
| `failing` | 기동에 실패해 재시도 중 |
| `preparing` | 번들을 받고 컴파일하는 중 |
| `starting` | 실행을 시작하는 중 |
| `checking` | 실행 중이며 readiness 확인을 기다림 |

다음은 받아들이는 한계입니다.

- 단계는 표시용이며 라우팅 스냅숏 주기(250ms)와 페이지 주기(0.5초)만큼 늦을 수 있습니다.
- 번들 받기와 컴파일은 구분하지 않습니다.
- 실행이 0개일 때 접근한 링크 미리보기나 크롤러도 로비를 받을 수 있습니다. `503`이라 색인되지는 않습니다.
- 로비의 문구와 모양은 바꿀 수 없습니다.
- 롤링 교체 중에는 이전 실행이 응답하므로 로비가 뜨지 않습니다.
