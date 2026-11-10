# 외부 플랫폼 연동 이벤트 처리 엔진

> **재구성본 안내.** 이 저장소는 회사 코드가 아닙니다. 전 직장에서 단독 설계·구현하고 운영한(2024.08 ~ 2025.08 개발·개선, 2025.11까지 운영) 외부 플랫폼 연동 이벤트 처리 엔진의 설계를, 퇴사 뒤 회사 코드·데이터 없이 처음부터 다시 구현했습니다. 회사·고객사 이름과 실제 업무 데이터·API는 넣지 않았고, 구현과 테스트 작성에는 AI 코딩 에이전트를 썼습니다. 본문의 "운영"은 재직 중 실제로 운영한 내용, "공개 재구성"은 이 저장소에만 있는 내용이며, 둘의 경계는 끝의 [`공개 코드와 운영 범위`](#공개-코드와-운영-범위)에 표로 정리했습니다.

> 초기에는 컨슈머가 외부 이벤트를 받는 즉시 동기 처리해, 특정 이벤트 타입에 트래픽이 몰리면 다른 타입의 소비까지 지연되고 Pod 재시작으로 이어졌습니다. 처리 결과도 여러 서비스에 흩어져, 장애 시 여러 서비스 로그로 처리 누락 지점을 추론한 뒤 이벤트를 수동 생성해야 했습니다.
>
> 수신은 이벤트 영속화만 하고 실행은 수신 트랜잭션 밖에서 비동기로 돌리도록 나눴습니다. 이벤트는 순서 보장의 단위로 `(type, key)`가 같은 것만 직렬 처리하고, 액션은 실행·재시도의 단위로 액션별 결과와 실패 trace를 실행 원장에 남겨 미완료 액션만 다시 실행합니다.
>
> 분리 이후 소비 지연과 Pod 재시작은 재발하지 않았고, 복구는 로그 추적·누락 추론·수동 재생성에서 원장 상태 확인·미완료 액션 재시도로 바뀌었습니다. 그 대가로 같은 key의 직렬 병목과 DB polling의 수초 지연을 받아들였습니다.

## 장애 복구 절차의 변화

| 이전 | 이후 |
|---|---|
| 이벤트 흐름 파악 → 여러 서비스 로그 확인 → 처리 누락 추론 → 이벤트 수동 생성 → 처리 확인 | 실행 원장 확인 → 완료 액션 제외 → 미완료 액션 재시도 |

수신과 실행을 나눈 뒤 소비 지연과 Pod 재시작은 다시 관측되지 않았습니다. 정량 지표는 남아 있지 않아, 대표 결과는 **복구 절차와 판단 기준이 바뀐 사실**로 한정합니다.

## 왜 실행 원장이 필요했나

- **수신 경로로 번지는 지연** — 컨슈머가 수신 즉시 처리해, 한 이벤트 타입에 트래픽이 몰리거나 외부 호출·파일 전송이 늦어지면 다른 타입의 소비까지 밀리고 Pod 재시작으로 이어졌습니다.
- **분산된 처리 결과** — 각 마이크로서비스가 이벤트를 직접 처리해 브로커 수신 이후의 전체 진행 상태와 실패 위치를 한곳에서 확인할 수 없었습니다.
- **이벤트별 순서 기준** — 정산·작업 상태 변경은 같은 대상의 순서가 중요했지만, 서로 다른 대상까지 모두 직렬화할 필요는 없었습니다.
- **서로 다른 자원 비용** — 파일 복사·대용량 전송처럼 무거운 액션은 다른 이벤트와 별도의 동시 실행·배치 격리가 필요했습니다.
- **운영 조건** — 수초 지연을 허용했고 높은 처리량보다 업무별 순서와 복구 가능성이 더 중요했습니다.

## 이벤트·액션 2계층 처리 흐름

**외부 이벤트·API 요청을 영속화한 뒤, 이벤트는 순서의 단위로 고르고 액션은 실행·재시도의 단위로 실행·추적하는 처리 엔진.**

**파이프라인** — 입력 정규화·액션 분해 → 같은 대상(key) 순서·다른 대상 병렬 실행 → 단계별 격리 → 완료 액션 제외·미완료 액션 재호출 → 액션별 상태 추적.

```mermaid
flowchart LR
    SRC["외부 이벤트 · API"] -->|수신·정규화| ING["Ingress<br/>수신-처리 격리"]
    ING -->|즉시 영속화| STORE[("실행 원장<br/>작업 후보 선별")]
    STORE -->|폴링| SEL["SyncSelector<br/>(type,key) 이중 FIFO"]
    SEL -->|"같은 key · 직렬"| DISP["ActionDispatcher<br/>완료 액션 제외 · 상태 전이"]
    SEL -->|"다른 key · 병렬"| DISP
    DISP <-->|자원 점유 격리| LIM["ConcurrencyLimiter<br/>프로세스 로컬 상한"]
```

### 원장 생성 — 입력 정규화, 액션 단위 분해·상태 기록

**이벤트 드리븐 통신에서 흩어졌던 처리 상태를 영속 레코드로 모으고 액션 단위로 분해해, 실패 지점과 재시도 기준을 조회 가능한 상태로 만든다.**

- **즉시 영속 적재** — 수신 즉시 `SyncRequest` 레코드로 적재해, 휘발하던 이벤트가 조회 가능한 상태로 남아 추적 시작점 확보.
- **입력 중복 방어 — 공개 재구성에서 보강** — `IdempotentReceiver`가 `externalId` 기준 중복 적재를 막는다. 이 공개 코드의 방어를 실제 운영 구현의 성과로 확장하지 않는다.
- **액션 분해** — `InboundMapper.map`이 요청 1건을 액션 N개로 분해해 `SyncRequest`에 채워, 액션별 독립 추적·재개 단위를 확정.
- **입력 정규화·대칭** — EVENT와 API를 `InboundMapper.supports()`가 같은 레코드로 정규화하고, 처리측 `SyncActionProcessor.supports()`도 같은 자기등록 패턴을 따름.
- **경계·교체점** — 수신→액션은 **단방향** 흐름이고 공개 코드는 `InboundMapper`와 `SyncActionProcessor`를 확장점으로 제공한다. 실제 운영에서 새 이벤트 종류를 추가할 때는 enum·payload mapping·key resolver·action type·processor 구현과 배포가 필요했다.
- **조회 가능한 상태** — 요청 전체 `status`, 액션별 `result`, 실패 `failureTrace`를 한 레코드에 보존해 실패 위치와 재시도 범위를 확인한다.
- **전이 사유 분리** — sealed `Transition`이 경합·실패·timeout을 구분해 왜 재큐잉되거나 종료됐는지를 타입으로 남긴다.

이 원장은 발행할 이벤트를 저장하는 전통적인 Outbox가 아니라, **수신 이벤트와 이후 처리 상태를 보존하는 Inbox/processing ledger**에 가깝습니다.

### 순서 — 같은 key 직렬, 다른 key 병렬 (`key 윈도우`)

**순서 보장 범위를 동적 key로 좁혀 per-key 직렬·key 간 병렬을 양립했습니다.** 같은 정산 대상의 이벤트는 직렬로, 서로 다른 대상과는 병렬로 실행합니다.

- **이중 FIFO 게이트** — `SyncSelector`가 1차로 청크 내 그룹별 최古 1건을 고르고, 2차로 전역 형제를 재조회해 청크 경계 너머 더 오래된 형제까지 차단하므로 같은 key 순서 불변. key 단위는 코어 비종속, 구현자가 타입별로 정의. 2차 전역 형제 재조회는 공개 재구성에서 더한 단계다.
- **DB 선별과 claim** — 수초 지연을 허용하고 처리량보다 순서·복구를 우선한 조건에서, 순서 선별과 처리 상태를 한 저장소에 뒀다. 운영 DB adapter는 `SKIP LOCKED`로 다중 워커의 동일 row 동시 claim을 피했으며, 공개 저장소에는 SQL adapter가 포함되지 않는다.
- **동시 실행 상한** — 운영에서는 부하가 큰 파일 전송 처리기가 다른 이벤트 실행을 늦추는 것을 확인하고 처리기별 세마포어로 동시 실행 수를 제한했다. 공개 재구성은 이를 공통 `ConcurrencyLimiter`로 정리했으며, 단일 프로세스 안의 상한이라 여러 pod를 합친 전역 제한이나 처리량 안정성을 보장하지 않는다.
- **디스패치** — `ActionDispatcher`가 각 액션을 `processorFor`(supports 매칭)로 타입별 프로세서에 보내 처리하고, `ActionOutcome`→`Transition`으로 종합.
- **공개 코드의 병렬 범위** — 공개 코드의 `SyncScheduler.tick()`은 한 라운드에 함께 고른 key별 head를 차례로 dispatch한다. 공개 코드로 확인되는 것은 다른 key가 같은 라운드에 함께 선별되는 데까지다.

### 격리 — 단계마다 장애 전파 차단

수신·claim 경쟁·자원·배치에서 장애 모습이 달라 단계별 격리를 두고, 앱 경계 밖은 인프라 배치로 보완했습니다.

- **수신-처리 격리** — *네트워크·파싱 실패* 차단: `Ingress`가 이벤트를 즉시 영속화하고 폴러가 비동기 처리해, "수신 장애 ≠ 처리 장애"로 재시도 기반 확보.
- **동일 작업 동시 claim 회피 — 운영 DB adapter** — `SKIP LOCKED`로 잠긴 row를 다른 폴러가 동시에 가져가지 않게 했다. 이는 입력 이벤트 중복 방지나 외부 액션의 exactly-once 보장과는 다르다.
- **자원 점유 격리** — *파일 복사처럼 무거운 액션의 자원 포화* 차단: 프로세서가 `ConcurrencyLimiter`를 선언하면 베이스 `SyncActionProcessor`가 `handle`을 감싸 동시 실행을 제한하고, 슬롯 초과는 `ContentionException`으로 양보.
- **배치 격리 — 운영 배포 설정** — 앱 동시성 제한 너머에서는 `podAntiAffinity`로 자원 점유 파드를 노드에 분산했다. 해당 Kubernetes 설정은 공개 저장소에 포함되지 않는다.

### 복구 — 경합 ≠ 실패, 완료 액션 제외·미완료 재호출

**분산 처리에선 일시적 경합(자원 슬롯 초과·다운스트림 혼잡)과 영구 실패가 한 예외 흐름에 섞임. 경합을 실패로 오분류하면 정상 작업이 조기 종료(false ERROR).**

```mermaid
stateDiagram-v2
    [*] --> WAITING
    WAITING --> PROCESSING: 진입 (tryCount+1)
    PROCESSING --> COMPLETED: 전 액션 성공
    PROCESSING --> WAITING: 순수 경합 (tryCount−1 반납)
    PROCESSING --> WAITING: 실패 & 한도 내 (한도 소비)
    PROCESSING --> ERROR: 실패 & 한도 초과
    COMPLETED --> [*]
    ERROR --> [*]
```

- **경합은 한도 미소비** — 슬롯이 차 밀려나거나 다운스트림이 혼잡한 것은 실패가 아니라 경합이라, 시도를 **반납**(`tryCount-1`)해 한도를 쓰지 않음. 일시 경합이 false ERROR로 떨어지지 않는 근거.
- **실패만 한도 소비·단조 종료** — 실제 실패만 `tryCount` 소비하되 한 라운드에 실패가 섞이면 **실패 우선**, 한도 초과 시 `ERROR`로 종료해 무한 재시도 방지.
- **전진 복구** — 성공한 액션은 원장의 결과를 기준으로 제외하고 미완료 액션만 재호출한다. 다만 외부 액션 성공 후 원장 기록 전에 종료되면 다시 호출될 수 있으므로, downstream side effect의 멱등성은 별도 책임이다.
- **교체점** — 경합 신호는 구현자가 `ContentionException`으로 던지고, 코어는 판정만.

## 선택과 대가

- **순서 단위 = key — 전역 전순서를 내주고 순서·처리량 양립을 택함.** 도메인 순서 요구가 엔티티 단위라는 전제의 의도된 경계. 전역 순서가 필요해지면 단일 직렬로 좁혀 처리량을 내주는 교환.
- **DB 네이티브 claim에 의존.** 단일 DB의 `SKIP_LOCKED`로 워커 간 claim을 조정해 별도 락 저장소 없이 실행 경계를 닫았습니다. 대신 정확성이 DB 계약에 종속되며, 공개 코드는 repository 계약과 인메모리 테스트만 포함하므로 SQL 동시성 자체를 증명하지 않습니다.
- **격리를 앱 코드에 가두지 않고 인프라 배치까지 확장.** 노드 단위 장애까지 줄이는 대신 `podAntiAffinity` 같은 배치 설계·운영을 함께 짊어졌다. 공개 저장소에는 해당 manifest가 없다.
- **통합 폴링 — 한 스캐너 정지 시 전체 지연을 감수하고 일관 관리를 택함.** 단일 스캐너가 병목이 되면 샤딩·다중화로 분할.
- **재시도는 외부 효과 기준 at-least-once 경계를 가짐.** timeout 재큐잉이나 외부 액션 성공 후 원장 기록 전 종료에서는 중복 호출 가능성이 남는다. 브릿지는 완료 기록을 기준으로 재호출 범위를 줄이지만 downstream exactly-once까지 보장하지 않는다.
더 낮은 지연이나 훨씬 높은 처리량이 필요해지면 브로커 파티셔닝과 별도 Inbox 원장을 결합하는 구조를 재검토할 수 있습니다. 이는 당시 선택을 꾸미는 근거가 아니라 현재 관점의 확장 조건입니다.

## 공개 코드와 운영 범위

| 구분 | 이 README에서 다루는 범위 |
|-|-|
| 실제 운영 경험 | 수신과 실행의 분리, 이벤트·액션 2계층 처리 모델과 실행 원장, 이벤트별 `(type, key)` 순서 정책, `SKIP LOCKED` 선별 잠금, 액션 결과·실패 trace와 미완료 액션 재시도, 처리기별 동시 실행 상한(세마포어), 같은 방식으로 이벤트 14종까지 확장 |
| 공개 재구성 코드 | 요청·액션 상태 모델, key별 oldest-first 선별, 완료 액션 제외, 실패·경합·timeout 전이, 프로세스 로컬 동시성 제한 |
| 공개 재구성에서 더하거나 바꾼 것 | `externalId` 멱등 수신(`IdempotentReceiver`), 청크 경계 너머 전역 형제 재조회, 처리기별 세마포어를 공통 `ConcurrencyLimiter`로 정리 |
| 공개 범위 밖 | 실제 PostgreSQL `SKIP LOCKED` adapter와 SQL, 외부 플랫폼 API 호출·파일 전송 구현 |

### 새 이벤트의 확장 경계

- **공통 선택·상태 전이·재시도 규칙을 재사용.** 새 이벤트마다 실행 기반을 다시 만들지는 않았지만, 실제 추가 작업이 설정만으로 끝난 것은 아니다. 운영에서는 이 방식으로 이벤트를 14종까지 늘렸다.

| 새 이벤트 종류 추가 | 직접 구현하면 | 이 브릿지에선 |
|---|---|---|
| 순서 보장 | 매번 직렬화 로직 작성 | 이벤트 특성에 맞는 **key resolver 정의** |
| 상태 · 재시도 | 요청별 상태 관리 재작성 | 공통 실행 원장과 전이 규칙 재사용 |
| 수신 · 처리 | 파서 · 파이프라인 재작성 | enum·payload mapping·action type과 정해진 mapper·processor 인터페이스 구현 후 배포 |

### 코드에서 확인할 것

| 확인할 질문 | 대표 코드 | 대표 테스트 |
|---|---|---|
| 요청·액션·결과/trace는 어떻게 보존되는가 | [`SyncRequest.kt`](src/main/kotlin/dev/portfolio/syncbridge/model/SyncRequest.kt) | [`ActionDispatcherTest.kt`](src/test/kotlin/dev/portfolio/syncbridge/process/ActionDispatcherTest.kt) |
| key별 oldest-first는 어떻게 고르는가 | [`SyncSelector.kt`](src/main/kotlin/dev/portfolio/syncbridge/select/SyncSelector.kt) | [`SyncSelectorTest.kt`](src/test/kotlin/dev/portfolio/syncbridge/select/SyncSelectorTest.kt) |
| 완료 액션 제외와 상태 전이는 어디서 일어나는가 | [`ActionDispatcher.kt`](src/main/kotlin/dev/portfolio/syncbridge/process/ActionDispatcher.kt) | [`ActionDispatcherTest.kt`](src/test/kotlin/dev/portfolio/syncbridge/process/ActionDispatcherTest.kt) |
| timeout 재큐잉은 어떻게 결정하는가 | [`SyncScheduler.kt`](src/main/kotlin/dev/portfolio/syncbridge/schedule/SyncScheduler.kt) | [`SyncSchedulerTest.kt`](src/test/kotlin/dev/portfolio/syncbridge/schedule/SyncSchedulerTest.kt) |
| 공개 재구성의 중복 수신 방어는 무엇인가 | [`IdempotentReceiver.kt`](src/main/kotlin/dev/portfolio/syncbridge/ingress/IdempotentReceiver.kt) | [`IdempotentReceiverTest.kt`](src/test/kotlin/dev/portfolio/syncbridge/ingress/IdempotentReceiverTest.kt) |
| 프로세스 로컬 동시 실행 상한은 어디에 있는가 | [`ConcurrencyLimiter.kt`](src/main/kotlin/dev/portfolio/syncbridge/process/ConcurrencyLimiter.kt) | [`ConcurrencyLimiterTest.kt`](src/test/kotlin/dev/portfolio/syncbridge/process/ConcurrencyLimiterTest.kt) |

순수 Kotlin 단일 모듈 — 수신·선별·처리·스케줄 결정 로직 + 인메모리 페이크 저장소 기반 단위 테스트 45건.

- **구성**: `ingress`(수신·멱등) · `model`(레코드·상태 전이) · `select`(key 윈도우 선별) · `process`(디스패치·동시 실행 제한) · `schedule`(폴링·재진입 가드)
- **환경**: `./gradlew test` (JDK 17 / Gradle 8.7) · 의존성: kotlin-stdlib · kotlinx-coroutines · kotest.
