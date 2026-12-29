# App 미리보기

HTTP App에 `previews`를 선언하면 controller가 레지스트리 저장소의 태그를 따라가며, 태그마다 `<별칭>--<domain>`으로 뜨는 미리보기를 만들고 내립니다. CI는 번들을 레지스트리에 push하기만 하면 됩니다. 관리 API 권한이나 App 선언 변경이 필요 없습니다.

```yaml
alias: hello
domain: hello.example.com
manifest:
  bundle:
    url: https://assets.example.com/hello.tar.gz
previews:
  source: registry.example.com/app/hello   # 태그를 읽을 저장소
  tags: "preview-*"                        # 생략하면 preview-*
  max: 5                                   # 생략하면 5, 최대 50
  ttlMs: 604800000                         # 생략하면 만료 없음
  secrets:                                 # 미리보기에만 주는 Secret
    - env: API_TOKEN
      secretKeyRef: {name: hello-preview, key: token}
```

```sh
# 브랜치의 번들을 미리보기 태그로 올립니다. 파일 하나를 layer 하나로 올리면 됩니다.
oras push registry.example.com/app/hello:preview-pr-12 hello.tar.gz
# https://pr-12--hello.example.com 에서 확인합니다.

wafl app get @hello                  # status.previews 에 태그별 상태
wafl app logs -f @hello --preview pr-12
```

## 무엇이 만들어지는가

미리보기 하나는 controller가 만드는 **App 하나**입니다. 이름은 `<별칭>--<App 이름>`, domain은 `<별칭>--<domain>`이고 원래 App이 소유합니다. 그래서 라우팅, 첫 요청 기동, 로그, 회수는 다른 App과 같은 경로를 씁니다. `wafl app list`에도 나오며 `status.previewOf`가 원래 App을 가리킵니다.

| 항목 | 미리보기 App의 값 |
| --- | --- |
| 번들 | 태그가 가리키는 manifest의 번들 layer (`<source>/v2/<name>/blobs/<digest>`와 그 digest) |
| `manifest`의 env·memory·port·소켓, `readiness`, `rollout` | 원래 App에서 물려받습니다 |
| `scaling` | `min: 0`, `max: 1` 고정. `target`과 대기·유휴 시간, [`lobby`](autoscaling.md#로비-페이지)는 원래 App에 `scaling`이 있으면 그 값 |
| `secrets` | **물려받지 않습니다.** `previews.secrets`만 받습니다 |

원래 App의 설정을 바꾸면 다음 조정에서 미리보기에도 반영됩니다. 미리보기 App은 `wafl app patch`나 `erase`로 직접 바꿀 수 없습니다(`failed_precondition`). 원래 App의 `previews`나 레지스트리 태그를 바꿉니다. 원래 App을 지우면 미리보기도 함께 지워집니다.

Secret을 물려주지 않는 이유는, 태그를 올릴 수 있는 사람이 리뷰 없이 그 Secret으로 코드를 실행하게 되기 때문입니다. 미리보기에 필요한 값은 `previews.secrets`에 따로 적습니다.

## 태그와 별칭

- `tags`는 접두사 뒤에 `*` 하나가 붙는 형태입니다. `*`에 해당하는 부분이 별칭이 됩니다.
- 별칭은 소문자와 숫자만 남기고 나머지 문자의 연속은 `-` 하나로 바꿉니다. `preview-Feat_Login.v2`는 `feat-login-v2`입니다. 별칭에는 `--`가 들어가지 않습니다.
- `<별칭>--<domain>`의 첫 label이 63자를 넘거나 전체가 253자를 넘으면 그 태그는 `Invalid`입니다.
- 두 태그가 같은 별칭이 되면 먼저 관측한 태그가 별칭을 갖고, 나중 태그는 `Conflict`입니다. 새 태그가 실행 중인 미리보기를 빼앗지 않습니다. 별칭을 가진 태그는 새 번들을 push해도 별칭을 유지하고, 지워지거나 만료되면 다음 태그가 별칭을 얻습니다.
  - 미리보기 App이 아직 없을 때 별칭이 같은 태그가 여럿이면 관측한 시각이 이른 태그가 별칭을 갖고, 시각이 같으면 어느 태그가 가질지 보장하지 않습니다.
- 같은 이름의 App이나 같은 domain이 이미 있으면 그 미리보기는 `Rejected`이고 기존 App은 바뀌지 않습니다.

## 개수와 수명

레지스트리의 태그 목록에는 시각이 없습니다. controller는 태그를 **그 digest로 처음 관측한 시각**을 `status.previews[].dateChange`에 기록하고, 이 시각으로 순서와 수명을 정합니다. 이 기록은 App의 status에 있으므로 controller가 재시작하거나 leader가 바뀌어도 유지됩니다.

- `max`: 가장 최근에 바뀐 태그부터 `max`개만 띄웁니다. 나머지는 `OverLimit`이고 실행을 만들지 않습니다. 앞의 태그가 사라지면 다음 태그가 자리를 얻습니다.
- `ttlMs`: 태그가 마지막으로 바뀐 뒤 이 시간이 지나면 `Expired`가 되어 내려갑니다. 태그가 레지스트리에 남아 있어도 다시 뜨지 않고, 새 번들을 같은 태그로 push하면 다시 뜹니다.
- 태그를 지우면 미리보기도 내려갑니다. 같은 태그를 다시 push하면 같은 주소의 미리보기가 새 번들로 바뀝니다.

## 상태

`wafl app get`의 `status.previews`는 맞는 태그 전부를 보입니다.

| `state` | 의미 |
| --- | --- |
| `Active` | 미리보기 App이 있습니다. `app`, `domain`이 채워집니다 |
| `Expired` | `ttlMs`가 지났습니다 |
| `OverLimit` | `max`개보다 뒤에 있습니다 |
| `Conflict` | 다른 태그가 같은 별칭을 갖고 있습니다 |
| `Invalid` | 별칭을 만들 수 없거나, 이름이 너무 길거나, manifest에서 번들 layer를 찾을 수 없습니다 |
| `Rejected` | 이름이나 domain이 다른 App의 것이거나 미리보기 App이 거절됐습니다 |

레지스트리를 읽지 못했거나 선언을 따를 수 없으면 `status.previewsMessage`에 이유가 남습니다(Kubernetes에서는 `Previews` condition). **레지스트리를 읽지 못한 동안에는 아무것도 내리지 않습니다.** 마지막으로 읽은 태그 표로 계속 서빙하고 `ttlMs`만 계속 적용합니다.

`source`나 `tags`를 바꾼 직후와 leader가 바뀐 직후에는 레지스트리를 처음 읽는 데 성공할 때까지 미리보기 App을 만들거나 고치지 않습니다. 원래 App의 설정 변경도 그 뒤에 반영되고, 아직 App이 없는 미리보기는 그동안 `Rejected`로 보입니다.

## 레지스트리

- controller가 30초마다 `tags/list`와 태그별 manifest를 읽습니다. 저장소 하나에서 접두사가 맞는 태그는 이름순으로 200개까지 따라갑니다.
- **익명 읽기만 지원합니다.** runner가 번들을 받을 때도 자격 증명을 쓰지 않으므로, blob을 토큰 없이 내려 주는 레지스트리여야 합니다. 익명 pull에도 토큰 교환을 요구하는 레지스트리(GHCR, Docker Hub 등)는 아직 쓸 수 없습니다.
- `source`에 scheme이 없으면 https입니다. 클러스터 안의 평문 레지스트리는 `http://registry.wafl-system:5000/app/hello`처럼 적습니다.
- manifest의 layer가 하나면 그것이 번들입니다. 여러 개면 media type이 `application/vnd.wafl.bundle.v1.tar+gzip`인 layer 하나가 번들입니다. image index는 지원하지 않습니다.
- 번들 layer의 digest는 압축된 `tar.gz` 그대로의 sha256이어야 합니다. `oras push`로 파일을 올리면 그렇게 됩니다.

## 플랫폼이 준비할 것

- `<별칭>--<domain>`이 proxy에 닿도록 와일드카드 DNS와 인증서(`*.example.com`)를 준비합니다. 별칭은 domain의 첫 label 앞에 붙으므로 기존 와일드카드 하나로 덮입니다.
- controller Pod와 runner Pod에서 레지스트리로 가는 연결을 허용합니다.
- 앞단에서 인증을 건다면 미리보기 호스트에도 같은 규칙이 적용되게 합니다.

## 범위 밖

- TCP listener App의 미리보기
- 자격 증명이 필요한 레지스트리, 레지스트리 알림(webhook)에 의한 즉시 반영
- 미리보기별 `scaling` 조정
