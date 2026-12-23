# event-batch-pipeline

[![CI](https://github.com/Monoreil/event-batch-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/Monoreil/event-batch-pipeline/actions/workflows/ci.yml)

> 이벤트 수집 API → Kafka → Consumer(멱등 적재 · 재시도 · DLQ) → Spring Batch 일자별 집계 → JWT 인증 메트릭 조회 API

`@Monoreil` (Hyeongmin Lee)의 백엔드 포트폴리오 샘플 프로젝트입니다.
Java 17 / Spring Boot 3.5 / Spring Batch / Spring Kafka / MyBatis(H2·PostgreSQL) / JWT 를 사용해
**대용량 이벤트 수집·집계 파이프라인을 운영 관점(멱등성, 장애 격리, 재처리, 재실행 안전성, 관측성)까지 고려해 설계**했습니다.

---

## 1. 프로젝트 개요

- **목적**: 클라이언트가 보낸 이벤트를 안전하게 수집하고(중복·재시도에도 한 번만 반영), Kafka 기반 비동기 파이프라인으로 적재한 뒤, Spring Batch 로 일자·이벤트 타입별 건수와 고유 사용자 수를 집계해 JWT 로 보호된 API 로 조회한다.
- **특징**
  - `./gradlew test` 만으로 **Docker 없이** 전체 검증(H2 + EmbeddedKafka) 완료
  - JaCoCo **라인 커버리지 99.8%** (단위·슬라이스·통합 테스트 92개)
  - DLQ 조회·재처리 API 로 운영 장애 대응 흐름까지 API 화
  - Spring Batch **청크 트랜잭션 + UPSERT + 재시작(restart)** 테스트 포함

---

## 2. 아키텍처

```mermaid
flowchart LR
    C[Client] -->|POST /api/v1/events<br/>Idempotency-Key| API[EventController]
    API --> ING[EventIngestionService]
    ING -->|1. PK 선점| IDEM[(event_idempotency)]
    ING -->|2. publish eventId key| PUB[KafkaEventPublisher]
    PUB --> T1[(events.raw topic)]

    T1 --> CON[EventConsumer<br/>@KafkaListener]
    CON --> PROC[EventProcessingService<br/>검증 + 멱등 INSERT]
    PROC --> DB[(event_record)]
    PROC -.->|DuplicateKeyException 무시| DB

    CON -.->|재시도 소진 / 비재시도 오류| EH[DefaultErrorHandler]
    EH --> DLQS[DlqService]
    DLQS --> DLQT[(events.dlq topic)]
    DLQS --> DLQDB[(event_dlq 테이블)]

    DLQDB -->|GET /api/v1/events/dlq<br/>POST /api/v1/events/dlq/{id}/retry| DLQAPI[DlqController]
    DLQAPI --> DLQS

    DB --> JOB[DailyAggregationJob<br/>Reader: event_type<br/>Processor: COUNT / COUNT DISTINCT<br/>Writer: UPSERT]
    JOB --> METRIC[(daily_event_metric)]

    METRIC -->|GET /api/v1/metrics/daily?date=| MAPI[MetricsController]
    DB -->|totalUniqueUsers| MAPI
    MAPI --> AUTH[JWT Filter]
    DLQAPI --> AUTH
```

### 데이터 흐름 (ASCII)

```
POST /api/v1/events (Idempotency-Key)
   │ ① event_idempotency PK INSERT 로 선점 (중복이면 즉시 DUPLICATE 응답)
   │ ② Kafka events.raw 토픽에 eventId 를 key 로 발행 (실패 시 ① 보상 삭제)
   ▼
EventConsumer(@KafkaListener)
   │ ③ payload 역직렬화·검증
   │ ④ event_record INSERT — event_id UNIQUE 로 중복 메시지 흡수
   │ ⑤ 실패 시: 일시적 오류는 backoff 재시도(기본 3회) → 소진 시 DLQ
   │           검증 오류(InvalidEventPayloadException)는 재시도 없이 즉시 DLQ
   ▼
DLQ: event_dlq 테이블 INSERT + events.dlq 토픽 발행
   │ ⑥ 운영자는 GET /api/v1/events/dlq 로 조회, POST .../{id}/retry 로 재처리
   ▼
POST /api/v1/metrics/aggregate?date=YYYY-MM-DD (JWT)
   │ ⑦ Spring Batch dailyAggregationJob (chunk 100)
   │    Reader: 해당 일자의 DISTINCT event_type
   │    Processor: COUNT(*) / COUNT(DISTINCT user_id)
   │    Writer: (metric_date, event_type) PK UPSERT → 재실행·재시작 안전
   ▼
GET /api/v1/metrics/daily?date=YYYY-MM-DD (JWT) → 일자별 집계 응답
```

---

## 3. 기술 스택

| 영역 | 기술 | 비고 |
|---|---|---|
| 언어/빌드 | Java 17 (`--release 17`), Gradle 8.14 (Wrapper) | JDK 21 로 빌드·실행 |
| 프레임워크 | Spring Boot 3.5.16 (Web, Validation, Security, Batch, JDBC) | |
| 메시징 | Spring Kafka 3.3 (`spring-kafka-test` EmbeddedKafka 포함) | KRaft 모드 Kafka 3.9 (compose) |
| 영속성 | MyBatis 3.0.5 (`mybatis-spring-boot-starter`), H2 2.3 / PostgreSQL 16 | mapper XML + `databaseId` 분기 |
| 인증 | JJWT 0.12.7 (HS256), Spring Security stateless filter chain | |
| 테스트 | JUnit 5, Mockito, MockMvc, `@SpringBootTest` + EmbeddedKafka | 92 tests |
| 커버리지 | JaCoCo 0.8.13 | 라인 99.8% |
| 로깅 | SLF4J + Logback, Spring Boot 구조화 로깅(ECS) + MDC `traceId` | |
| 인프라 | Dockerfile(멀티스테이지), docker-compose(PostgreSQL + Kafka KRaft), GitHub Actions CI | |

---

## 4. 핵심 설계 포인트

### 4.1 이벤트 수집 멱등성 — `Idempotency-Key` 선점 + 보상 삭제

- 클라이언트는 `Idempotency-Key` 헤더(또는 body 의 `idempotencyKey`)로 요청을 식별한다. 없으면 `400`.
- `event_idempotency(idempotency_key PK, event_id)` 에 **먼저 INSERT 해 성공한 요청만** 이벤트를 발행한다.
  - PK 충돌(`DuplicateKeyException`) → 기존 `eventId` 를 조회해 `200 OK` + `DUPLICATE` 로 응답(재발행 안 함).
  - Kafka 발행 실패 → 선점한 키를 **삭제(보상)** 하고 `503` 을 반환해, 클라이언트가 같은 키로 재시도할 수 있게 한다.
- **의도적으로 수집 메서드 전체에 `@Transactional` 을 걸지 않았다.**
  PostgreSQL 은 트랜잭션 안에서 제약 위반이 발생하면 이후 모든 쿼리가 실패하므로, "PK 충돌을 잡고 다시 조회"하는 흐름은 문장 단위(autocommit) 실행이어야 H2·PostgreSQL 모두에서 안전하게 동작한다.

### 4.2 Consumer 멱등 적재와 재시도 · DLQ

- `EventConsumer` 는 `events.raw` 를 소비해 `EventProcessingService.processRaw` 로 위임한다.
- `event_record.event_id` UNIQUE 제약 덕분에 **같은 메시지를 몇 번 처리해도 결과가 같다**(at-least-once 전달 → effectively-once 적재).
- `DefaultErrorHandler` 설정 (`KafkaConfig`):
  - `FixedBackOff(app.kafka.retry.backoff-ms, maxAttempts - 1)` — 기본 3회 시도.
  - `InvalidEventPayloadException`(JSON 파싱·필드 검증 실패)은 `addNotRetryableExceptions` 로 **재시도하지 않고 즉시 DLQ** 로 보낸다. 재시도해도 성공할 수 없는 메시지로 컨슈머가 막히는 것을 방지한다.
- DLQ 적재(`DlqService.capture`):
  1. `event_dlq` 테이블에 원본 payload, 원인 예외, 토픽/파티션/오프셋, 상태(`PENDING`) 저장
  2. 같은 내용을 봉투(envelope) JSON 으로 `events.dlq` 토픽에도 발행(다른 모니터링 소비자 구독용)
  3. DB 저장이 실패해도 토픽 발행은 시도하고, 어느 한쪽이 실패해도 원본 예외를 덮지 않는다. 예외 메시지는 `ListenerExecutionFailedException` 래퍼를 벗겨 **실제 원인 예외 타입과 메시지**를 남긴다.

### 4.3 DLQ 조회 · 재처리 API

| 메서드 | 경로 | 설명 |
|---|---|---|
| `GET` | `/api/v1/events/dlq?status=PENDING&limit=50` | 상태 필터(선택), 최신순 조회. limit 1~200 검증 |
| `POST` | `/api/v1/events/dlq/{id}/retry` | 적재된 payload 를 **동일 처리 서비스로 즉시 재처리**. 성공 시 `RETRIED`, 실패 시 `FAILED` + `retryCount` 증가. 이미 `RETRIED` 면 `409`, 없는 id 면 `404` |

- 재처리는 Kafka 재발행 대신 동기 재처리 후 결과를 바로 응답한다. 운영자가 재처리 결과를 즉시 확인할 수 있고, `event_id` UNIQUE 멱등성 덕분에 여러 번 눌러도 안전하다.

### 4.4 Spring Batch 일자별 집계 — 재실행·재시작 안전성

- Job: `dailyAggregationJob` / Step: `dailyAggregationStep` (chunk size 100, 기본 `DataSourceTransactionManager` 트랜잭션).
- **Reader**: `date` Job 파라미터로 해당 일자의 `DISTINCT event_type` 을 하나씩 반환 (`@BeforeStep` 에서 상태 초기화 → 같은 Reader 빈을 여러 실행에서 재사용해도 안전).
- **Processor**: 타입별 `COUNT(*)` 와 `COUNT(DISTINCT user_id)` 를 SQL 로 계산.
- **Writer**: `(metric_date, event_type)` PK 로 **UPSERT**.
  - MyBatis `DatabaseIdProvider` + mapper XML `databaseId` 로 DB 별 구문 분기
    - H2: `MERGE INTO ... KEY (metric_date, event_type) VALUES (...)`
    - PostgreSQL: `INSERT ... ON CONFLICT (metric_date, event_type) DO UPDATE SET ...`
  - 같은 날짜를 재실행해도 누적되지 않고 최신 원천 데이터로 덮어쓴다.
- **실패 복구**: Chunk 트랜잭션이 롤백되어 부분 적재가 남지 않으며, `JobOperator.restart(executionId)` 로 같은 JobInstance 를 재시작하면 완료된다. 통합 테스트에서 Writer 가 일부 upsert 후 실패하는 상황을 주입해 롤백·재시작·결과 정확성을 검증한다.
- **비즈니스 기준일(KST)**: `event_date` 컬럼을 적재 시 애플리케이션에서 `occurredAt` 을 `Asia/Seoul` 로 변환해 파생 저장한다. DB 타임존 함수에 의존하지 않아 H2/PostgreSQL 동작이 동일하고 `(event_date, event_type, user_id)` 인덱스를 그대로 탈 수 있다.

### 4.5 JWT 인증 (Stateless)

- `POST /api/v1/auth/token` — `{clientId, clientSecret}` 를 상수 시간 비교(`MessageDigest.isEqual`)로 검증 후 HS256 JWT 발급(issuer, sub, iat, exp).
- `JwtAuthenticationFilter` 가 `Authorization: Bearer <token>` 을 검증해 `SecurityContext` 구성. 토큰이 없으면 다음 필터로 넘기고(보호 API 는 `401 UNAUTHORIZED`), 토큰이 있으나 유효하지 않으면 즉시 `401 INVALID_TOKEN` 표준 오류 JSON 을 반환한다.
- `SessionCreationPolicy.STATELESS`, CSRF/폼로그인 비활성화. 공개 API 는 `POST /api/v1/auth/token`, `POST /api/v1/events` 뿐이다.
- JWT secret 은 32바이트 미만이면 애플리케이션 기동 시 실패(fail-fast).

### 4.6 전역 예외 처리 · 표준 오류 응답 · Correlation ID · 구조화 로깅

- `@RestControllerAdvice` + `ApiErrorResponse` 로 모든 오류를 동일 포맷으로 반환:

```json
{
  "timestamp": "2026-01-15T01:00:00Z",
  "status": 400,
  "code": "VALIDATION_ERROR",
  "message": "Request validation failed",
  "path": "/api/v1/events",
  "traceId": "5c1f9e66-...",
  "fieldErrors": [{ "field": "eventType", "reason": "eventType must be uppercase letters, digits or underscore (max 64)" }]
}
```

| HTTP | code | 발생 상황 |
|---|---|---|
| 400 | `VALIDATION_ERROR` / `INVALID_REQUEST` | Bean Validation 실패, 필수 파라미터/헤더 누락, 날짜 형식 오류, JSON 파싱 실패 |
| 401 | `UNAUTHORIZED` / `INVALID_TOKEN` | 인증 없음(EntryPoint) / 잘못된·만료된 JWT(필터) / 로그인 실패 |
| 404 | `NOT_FOUND` | DLQ id 없음 |
| 409 | `CONFLICT` | 이미 재처리된 DLQ |
| 503 | `EVENT_PUBLISH_FAILED` | Kafka 발행 실패(보상 삭제 후 재시도 안내) |
| 500 | `INTERNAL_SERVER_ERROR` / `BATCH_JOB_LAUNCH_FAILED` | 처리되지 않은 예외 / 배치 실행 실패 |

- `CorrelationIdFilter` (가장 높은 우선순위): `X-Correlation-Id` 를 이어받거나 UUID 생성 → MDC `traceId` + 응답 헤더 + 오류 body 에 포함.
- `logging.structured.format.console: ecs` — 콘솔 로그를 ECS JSON 으로 출력해 `traceId` 로 요청-로그를 바로 이어볼 수 있다.

---

## 5. API 명세

공통: 요청/응답 `application/json`, 오류 응답은 위 표준 포맷. `🔒` 는 `Authorization: Bearer <JWT>` 필요.

### 5.1 인증

| 메서드 | 경로 | 요청 | 응답 |
|---|---|---|---|
| `POST` | `/api/v1/auth/token` | `{"clientId":"demo-client","clientSecret":"demo-secret-change-me"}` | `200 {accessToken, tokenType:"Bearer", expiresInSeconds}` / `401` |

### 5.2 이벤트 수집

| 메서드 | 경로 | 헤더 | 요청 body |
|---|---|---|---|
| `POST` | `/api/v1/events` | `Idempotency-Key: <key>` (필수, body `idempotencyKey` 로 대체 가능) | 아래 표 참고 |

| 필드 | 타입 | 필수 | 제약 |
|---|---|---|---|
| `eventType` | string | ✔ | `^[A-Z][A-Z0-9_]{0,63}$` |
| `userId` | string | ✔ | 최대 64자 |
| `occurredAt` | ISO-8601 (`OffsetDateTime`) | ✔ | 예: `2026-01-15T10:00:00+09:00` |
| `properties` | object | | 자유 JSON |
| `idempotencyKey` | string | | 헤더가 없을 때 사용, 최대 128자 |

- 응답: 신규 `202 Accepted` `{"eventId":"<uuid>","status":"ACCEPTED","idempotencyKey":"..."}`
- 중복: `200 OK` `{"eventId":"<기존 eventId>","status":"DUPLICATE","idempotencyKey":"..."}`

### 5.3 메트릭

| 메서드 | 경로 | 인증 | 설명 |
|---|---|---|---|
| `GET` | `/api/v1/metrics/daily?date=YYYY-MM-DD` | 🔒 | 일자별 이벤트 타입별 `totalCount`, `uniqueUsers`, 그리고 전체 `totalCount`, `totalUniqueUsers` |
| `POST` | `/api/v1/metrics/aggregate?date=YYYY-MM-DD` | 🔒 | 해당 일자 집계 배치 즉시 실행 (미래 날짜 400) → `{jobName, executionId, status, date}` |

응답 예시 (`GET /api/v1/metrics/daily?date=2026-01-15`):

```json
{
  "date": "2026-01-15",
  "metrics": [
    { "eventType": "ORDER_COMPLETED", "totalCount": 2, "uniqueUsers": 2 },
    { "eventType": "PAGE_VIEW", "totalCount": 1, "uniqueUsers": 1 }
  ],
  "totalCount": 3,
  "totalUniqueUsers": 2
}
```

### 5.4 DLQ 운영

| 메서드 | 경로 | 인증 | 설명 |
|---|---|---|---|
| `GET` | `/api/v1/events/dlq?status=PENDING&limit=50` | 🔒 | `status` ∈ `PENDING·RETRIED·FAILED`(선택), `limit` 1~200(기본 50) |
| `POST` | `/api/v1/events/dlq/{id}/retry` | 🔒 | 재처리 → `200 DlqEvent` (성공 `RETRIED`, 실패 `FAILED`), `404`, `409` |

---

## 6. 프로젝트 구조

```
src/main/java/com/monoreil/eventpipeline
├── EventBatchPipelineApplication.java
├── batch/        DailyAggregationJobConfig, DailyEventTypeReader, DailyMetricProcessor, DailyMetricWriter
├── config/       AppConfig(Clock, ZoneId, DatabaseIdProvider), KafkaConfig, KafkaProperties,
│                 SecurityConfig, SecurityProperties
├── domain/       EventMessage, EventMetricRow, DlqEvent, DlqStatus, IngestResult, JobLaunchResult ...
├── dto/          EventIngestRequest/Response, DailyMetricsResponse, TokenRequest/Response, ApiErrorResponse ...
├── exception/    InvalidEventPayloadException, InvalidRequestException, NotFoundException, ConflictException ...
├── kafka/        EventPublisher, KafkaEventPublisher, EventConsumer
├── mapper/       EventRecordMapper, EventIdempotencyMapper, EventAggregationMapper, DlqMapper (MyBatis)
├── service/      EventIngestionService, EventProcessingService, DlqService, AuthService,
│                 MetricsQueryService, DailyAggregationService
└── web/          AuthController, EventController, MetricsController, DlqController,
                  GlobalExceptionHandler, CorrelationIdFilter, JwtAuthenticationFilter, JwtTokenProvider

src/main/resources
├── application.yml      # 프로필 기본 설정(PostgreSQL, Kafka, JWT, 집계 ZONE 등)
├── schema.sql           # PostgreSQL / H2(PostgreSQL 모드) 호환 DDL
└── mapper/*.xml         # MyBatis SQL (집계 UPSERT 는 databaseId 로 H2/PostgreSQL 분기)

src/test/java/com/monoreil/eventpipeline
├── service/ web/ kafka/ batch/   # 단위 · 슬라이스 테스트 (Mockito, standalone MockMvc)
└── integration/                  # @SpringBootTest + EmbeddedKafka + H2 통합 테스트 3종
    ├── EventPipelineIntegrationTest        (수집→중복→소비→DLQ→집계→조회, 401/409/404)
    ├── KafkaRetryAndDlqIntegrationTest     (일시적 오류 재시도 성공, 소진 후 DLQ, 비재시도 즉시 DLQ)
    └── BatchJobIntegrationTest             (집계·재실행 멱등성, 실패 Step 롤백·restart)
```

---

## 7. 로컬 실행 방법

### 7.1 사전 준비
- JDK 17 이상 (JDK 21 권장)
- Docker / Docker Compose (PostgreSQL·Kafka 기동용)

### 7.2 인프라 기동

```bash
docker compose up -d postgres kafka
# 애플리케이션까지 컨테이너로: docker compose --profile full up -d --build
```

### 7.3 애플리케이션 실행

```bash
./gradlew bootRun
# 또는 jar 로:
./gradlew bootJar -x test && java -jar build/libs/event-batch-pipeline-1.0.0.jar
```

기동 시 `schema.sql` 과 Spring Batch 메타 테이블이 자동 생성되고, `events.raw` / `events.dlq` 토픽이 KafkaAdmin 으로 자동 생성됩니다.

### 7.4 동작 확인 (curl)

```bash
# 1) JWT 발급
TOKEN=$(curl -s -X POST http://localhost:8080/api/v1/auth/token \
  -H 'Content-Type: application/json' \
  -d '{"clientId":"demo-client","clientSecret":"demo-secret-change-me"}' | jq -r .accessToken)

# 2) 이벤트 수집 (같은 Idempotency-Key 로 두 번 호출하면 두 번째는 200 DUPLICATE)
curl -s -X POST http://localhost:8080/api/v1/events \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-key-1' \
  -d '{"eventType":"ORDER_COMPLETED","userId":"user-1","occurredAt":"2026-12-22T10:00:00+09:00","properties":{"amount":15000}}'

# 3) 집계 배치 실행
curl -s -X POST "http://localhost:8080/api/v1/metrics/aggregate?date=2026-12-22" \
  -H "Authorization: Bearer $TOKEN"

# 4) 집계 조회
curl -s "http://localhost:8080/api/v1/metrics/daily?date=2026-12-22" \
  -H "Authorization: Bearer $TOKEN"

# 5) DLQ 조회
curl -s "http://localhost:8080/api/v1/events/dlq?status=PENDING" \
  -H "Authorization: Bearer $TOKEN"
```

> 기본 데모 자격 증명/시크릿은 로컬 개발용입니다. 운영 배포 시 `API_CLIENT_ID`, `API_CLIENT_SECRET`, `JWT_SECRET`(32바이트 이상) 환경변수를 반드시 주입하세요.

### 7.5 환경변수

| 변수 | 기본값 | 설명 |
|---|---|---|
| `DB_URL` / `DB_USERNAME` / `DB_PASSWORD` / `DB_DRIVER` | `jdbc:postgresql://localhost:5432/eventdb` / `event` / `event` / `org.postgresql.Driver` | 데이터소스 |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka 브로커 |
| `JWT_SECRET` | 로컬 개발용 기본값 | HS256 서명 키(32바이트 이상) |
| `JWT_EXPIRES_IN_SECONDS` | `3600` | 토큰 만료 |
| `API_CLIENT_ID` / `API_CLIENT_SECRET` | `demo-client` / `demo-secret-change-me` | 토큰 발급용 클라이언트 자격 증명 |
| `SERVER_PORT` | `8080` | |

---

## 8. 테스트 & 커버리지

```bash
./gradlew test jacocoTestReport
# 커버리지 게이트까지 함께: ./gradlew check
```

- **테스트는 Docker 없이 실행**됩니다. 테스트 프로필(`src/test/resources/application-test.yml`)이 인메모리 H2(`MODE=PostgreSQL`)와 `@EmbeddedKafka` 를 사용합니다.
- 테스트 컨텍스트(EmbeddedKafka 포함)는 `spring.test.context.cache.maxSize=1` 로 한 번에 하나만 유지해 적은 자원에서도 안정적으로 돌아갑니다.

### 최근 실행 결과 (2026-12-23, 로컬)

| 항목 | 값 |
|---|---|
| 테스트 수 | **92개 (실패 0, 스킵 0)** |
| 테스트 클래스 | 23개 (단위·슬라이스 20 + 통합 3) |
| 라인 커버리지 | **99.8% (562 / 563)** |
| 브랜치 커버리지 | 91.2% (124 / 136) |
| 인스트럭션 커버리지 | 99.5% (2473 / 2485) |
| 메서드 커버리지 | 99.4% (163 / 164) |

- `jacocoTestCoverageVerification` 으로 **라인 커버리지 80% 미만이면 빌드 실패**하도록 게이트를 걸어 두었습니다 (`./gradlew check`).
- HTML 리포트: `build/reports/jacoco/test/html/index.html`

### 테스트 구성 요약

| 구분 | 내용 |
|---|---|
| 단위 테스트 | 멱등 수집/처리, DLQ 캡처·재처리, JWT 발급·검증·만료·위조, 필터, 전역 예외 처리, 컨트롤러(MockMvc standalone), Kafka 발행/소비, Batch Reader·Processor·Writer |
| 통합 테스트 | 수집 API → Kafka → Consumer → 집계 Job → 메트릭 API 전 구간 + 인증/Correlation ID, 악성 메시지 DLQ 적재·조회·재처리, 일시적 오류 재시도 성공, 재시도 소진 후 DLQ, 비재시도 즉시 DLQ, 집계 재실행 멱등성, 실패 Step 롤백·restart |

---

## 9. CI (GitHub Actions)

`.github/workflows/ci.yml` — `main` push / PR 시:

1. JDK 21 (Temurin) + Gradle 캐시
2. `./gradlew --no-daemon test jacocoTestReport jacocoTestCoverageVerification`
3. Job Summary 에 JaCoCo 지표 표 작성, HTML/테스트 리포트 아티팩트 업로드

---

## 10. 면접에서 설명하기 좋은 설계 결정 요약

1. **"중복 수집"과 "중복 소비"를 다른 계층에서 막았다** — 수집 API 는 `Idempotency-Key` 선점으로 같은 요청의 재발행을 막고, Consumer 는 `event_id` UNIQUE 로 at-least-once 전달을 흡수한다. 수집 메서드에 `@Transactional` 을 걸지 않은 것도 PostgreSQL 의 제약 위반 후 트랜잭션 abort 동작을 고려한 선택이다.
2. **재시도 가능한 오류와 불가능한 오류를 구분했다** — `DefaultErrorHandler` + `FixedBackOff` 로 일시적 오류는 재시도하고, `InvalidEventPayloadException` 은 즉시 DLQ 로 보내 컨슈머가 poison message 로 막히지 않게 했다. DLQ 는 테이블(운영 API 용)과 토픽(모니터링 구독 용)에 동시에 남긴다.
3. **배치의 재실행·재시작 안전성을 DB 제약과 UPSERT 로 보장했다** — `(metric_date, event_type)` PK + MyBatis `databaseId` 분기(H2 `MERGE` / PostgreSQL `ON CONFLICT`)로 어떤 DB 에서든 같은 결과가 나오고, Chunk 트랜잭션 롤백·`JobOperator.restart` 를 통합 테스트로 검증했다.
4. **기준일 계산을 DB 가 아니라 애플리케이션에서 KST 로 파생 저장했다** — DB 타임존 함수 차이를 없애고 인덱스 `(event_date, event_type, user_id)` 를 그대로 활용한다.
5. **관측성을 요청 단위로 묶었다** — `X-Correlation-Id` → MDC `traceId` → 표준 오류 응답 `traceId` → ECS 구조화 로그까지 같은 값으로 이어진다.
