# 이스탄불 메트로버스 WiFi 승객 흐름 분석 시스템 — 전체 구조와 데이터 흐름

English: [ARCHITECTURE.md](ARCHITECTURE.md)

![시스템 전체 구성도](docs/images/architecture-ko.svg)

- 독자: 이 시스템을 개발한 본인. 2018년에 구현한 내용을 나중에 다시 파악하기 위한 기록이다
- 용도: 4개 프로그램의 책임 경계와 데이터 흐름을 파악한다
- 수준: 설계 수준(구성 요소, 인터페이스, 처리 규칙). 설정값과 코드 상세는 각 프로젝트의 소스를 참조한다
- 구성: 1~4절은 시스템 전체 설명(상위 디렉토리 `ARCHITECTURE-ko.md`와 동일), 5절은 이 디렉토리의 프로젝트(`http-receiver`) 상세이다
- 근거: 2026-12-18 기준 소스 코드와 설정 파일을 읽어 정리했다. 프로그램을 실행해 확인한 내용은 아니다

## 프로젝트 배경

이 프로젝트는 PoC/Trial 목적으로 개발되었으며 상용으로 사용되지는 않았다. 센서가 수집한 주변 스마트폰의 WiFi 데이터가 실제 스마트폰 수의 1/2에도 미치지 못했기 때문이다. 방문·이동을 계산하는 알고리즘은 유용했으나, WiFi 센서가 충분하고 유효한 수준의 데이터를 수집하지 못했다.

이 프로젝트는 처음에 Java로 급하게 시작했고, 이후 여유가 생겼을 때 Scala로 다시 개발했다. 그래서 Scala 소스에는 Java 방식의 코드가 레거시로 남아 있다. `null` 검사, `try`/`catch`를 사용한 예외 처리, 명령형 JDBC 코드가 그렇다. 나중에 추가한 부분, 예를 들어 JSON을 `Either`로 디코딩하는 코드와 `Option`으로 선언한 메시지 필드는 Scala다운 방식에 더 가깝다.

## 1. 요약

이 시스템은 메트로버스 역에 설치된 WiFi 센서가 감지한 단말(MAC)을 수집하여, 역별 시간대별 방문자 수와 역 간 이동량을 계산해 DB에 저장한다. 데이터는 `센서 → http-receiver → Kafka → collector → Kafka → analyzer → DB` 순서로 한 방향으로 흐른다.

코드에서 확인한 내용 중 기존 이해와 다른 점이 두 가지 있다.

1. **api-server는 웹 화면용 결과 조회 API가 아니다.** 센서 상태 보고를 받고(`/StatusReport`, `/StatusMessage`), collector에 센서-역 매핑 정보를 제공하는(`/StationLayoutInfo`, `/StationIdNameList`) 내부 지원 서버이다. 통계 테이블을 조회하는 엔드포인트는 없다. 웹 화면은 이 4개 프로젝트에 포함되지 않은 다른 프로그램이 DB를 직접 읽는 것으로 추정된다.
2. **collector의 통계 경로 필터가 센서 유형을 `gate`/`platform`으로 비교하고 있었다.** DB의 `SENSOR` 테이블은 `T`/`P`를 사용하므로 통계 경로에 데이터가 전달되지 않는 상태였고, 2026-12-18에 `T`/`P` 기준으로 수정했다(4.2절).

## 2. 전체 구성

```
 WiFi 센서
   │ HTTP POST
   ▼
┌──────────────────────┐   /StatusReport, /StatusMessage,      ┌──────────────────────┐
│ http-receiver        │   /StationLayoutInfo (프록시)          │ api-server           │
│ Node.js/Express :8080│ ────────────────────────────────────▶ │ Akka HTTP :9000      │
└──────────┬───────────┘                                       └───┬──────────────▲───┘
           │ /EventReceiver                                        │ 읽기/쓰기     │ 10분마다
           ▼                                                       ▼              │ 매핑 조회
   Kafka A (:9092)                                          metro_istanbul DB     │
   topic-wifi-data-trial                                    (SENSOR, STATION,     │
           │                                                 SensorStatus,        │
           ▼                                                 statusReport)        │
┌──────────────────────┐                                                          │
│ collector-stations   │ ─────────────────────────────────────────────────────────┘
│ Scala/Akka + Redis   │
└──────┬─────────┬─────┘
       │         │
       ▼         ▼
   Kafka B (:9093)
   topic-analyzer-trial      topic-device-log-trial
       │                              │
       ▼                              ▼
┌─────────────────────────────────────────────┐
│ analyzer (Scala/Akka + Quartz)              │
│  ConsumerActor ×10      LogProcessActor ×5  │
└──────┬──────────────────────────┬───────────┘
       ▼                          ▼
 metro_istanbul DB            ISTB1 DB
 global_dev_tbl               ISTB2 (단말 감지 원본 로그)
 station_stats_hourly/monthly
 flows_stats_hourly/monthly
```

| 프로그램 | 기술 | 입력 | 출력 | 책임 |
|---|---|---|---|---|
| http-receiver | Node.js, Express, kafka-node | 센서 HTTP POST | Kafka A | 센서 수신 창구. 수신 시각을 붙여 Kafka에 적재하고, 상태 관련 요청은 api-server로 전달 |
| collector-stations | Scala, Akka, Redis(Jedis) | Kafka A, api-server | Kafka B (2개 토픽) | 센서 묶음 메시지를 단말 단위 레코드로 분해하고, 역 정보를 붙이고, 중복을 제거 |
| analyzer | Scala, Akka, Quartz, HikariCP | Kafka B | MySQL/MariaDB | 방문·이동 통계 계산, 원본 로그 적재, 테이블 파티션 관리, 월간 집계 |
| api-server | Scala, Akka HTTP | HTTP | MySQL/MariaDB | 센서 상태 기록 및 센서 설정값 응답, 센서-역 매핑 제공 |

Kafka 브로커는 수집용(A, 포트 9092)과 분석용(B, 포트 9093)으로 분리되어 있다. collector와 analyzer는 각각 `/tmp/lock_collector`, `/tmp/lock_analyzer` 파일 잠금으로 중복 실행을 막는다.

## 3. 데이터 흐름

### 3.1 센서 → http-receiver → Kafka A

센서는 `POST /EventReceiver`로 JSON을 보낸다. http-receiver는 본문의 `SSID`(센서 ID), `EVENTS`(단말 목록), `version`을 읽어 다음 형태로 `topic-wifi-data-trial`에 적재하고, Kafka 전송 결과와 무관하게 즉시 `{status: 'ok'}`를 응답한다.

```json
{ "sensorID": "2804", "datetime": "<수신 시각 epoch ms>", "events": [ { "MAC": "...", "RSSI": -59, "DSSTATUS": 1 } ], "version": "S200-S" }
```

`datetime`은 센서가 보낸 시각이 아니라 서버 수신 시각에 `timezone_delta` 시간을 더한 값이다. 이후 모든 단계는 이 시각을 현지 시각으로 간주한다. 인증이나 입력 검증은 수행하지 않는다.

### 3.2 collector: 분해, 보강, 중복 제거

`ConsumerActor`(10개, 같은 컨슈머 그룹)가 메시지를 읽어 단말 하나당 `DeviceRecord` 하나로 분해한다. 이때 api-server에서 10분마다 갱신하는 매핑으로 센서 ID에서 센서 유형, 역 ID, 역 이름을 찾아 붙인다. 매핑에 없는 센서의 메시지와 `S200-S`가 아닌 버전의 메시지는 버린다.

```json
{ "sensorID": "2804", "sensorType": "P", "stationID": "28", "stationName": "Florya", "deviceID": "<MAC 또는 해시>", "power": -20, "dsStatus": 1, "datetime": "2018-09-03 11:43:45" }
```

분해된 레코드는 두 경로로 나간다.

| 경로 | 담당 액터 | 통과 조건 | 대상 토픽 |
|---|---|---|---|
| 통계 경로 | `ProducerActor` + `DoubleRedisHandler` | 같은 역에서 같은 단말이 5분 이내에 게이트 센서와 플랫폼 센서 양쪽에 감지되었을 때, 두 번째 감지 1건 | `topic-analyzer-trial` |
| 로그 경로 | `StationPassengerCounterActor` → `PassengerCountAggregateActor` | 센서 유형이 `P` 또는 `T`이고, 최근 30분 이내 레코드이며, 같은 역·단말 조합이 10초 이내(Redis)와 현재 30초 집계 구간(메모리) 안에서 처음일 때 | `topic-device-log-trial` |

통계 경로의 조건은 역을 지나가기만 한 단말을 제외하고 실제로 역에 진입한 단말만 세기 위한 것이다. Redis 키는 `gate##역#단말`, `platform##역#단말`, `p_count##역#단말` 형식이다.

### 3.3 analyzer: 통계 계산과 로그 적재

**통계 경로 (`ConsumerActor` ×10).** `global_dev_tbl`에 단말의 당일 상태(마지막 역, 마지막 감지 시각)를 유지하며, 레코드가 들어올 때마다 다음 규칙으로 처리한다.

| 단말의 당일 상태 | 처리 |
|---|---|
| 당일 기록 없음 | 단말 등록, 해당 역의 해당 시간대 방문 +1 |
| 같은 역, 마지막 감지 후 30분 초과 | 해당 역 방문 +1, 마지막 감지 시각 갱신 |
| 같은 역, 30분 이내 | 처리 없음 |
| 다른 역 | 새 역 방문 +1, 이동(이전 역 → 새 역) +1, 단말의 역과 시각 갱신 |

방문은 `station_stats_hourly`, 이동은 `flows_stats_hourly`에 기록한다. 두 테이블 모두 하루 한 행에 `hour_00`~`hour_23` 열을 두고 해당 시간 열을 1씩 증가시키는 구조이다.

**로그 경로 (`LogProcessActor` ×5).** 레코드를 메모리에 모았다가 1,000건이 되거나 5초가 지나면 `ISTB1.ISTB2` 테이블에 (센서 ID, 단말, RSSI, 시각)을 일괄 INSERT한다.

**주기 작업.**

- 매시간(`DailyScheduleActor`): 세 테이블의 오늘·내일 일 단위 파티션을 생성하고, 통계 테이블에는 `STATION` 목록 기준으로 0으로 채운 행을 미리 넣는다. `global_dev_tbl`은 3~4일 지난 파티션을 삭제한다.
- 월간 집계(`MonthlyJob`, Quartz): 지난달 시간대별 통계를 합산해 `station_stats_monthly`, `flows_stats_monthly`에 저장한다. 현재 트리거는 테스트용 5분 주기로 설정되어 있고, 매월 1일 실행 트리거는 주석 처리되어 있다.

### 3.4 api-server와 센서 상태 경로

센서는 http-receiver의 주소로 상태 보고도 보내며, http-receiver는 이를 api-server(포트 9000)로 프록시한다.

| 엔드포인트 | 호출자 | 동작 |
|---|---|---|
| `POST /StatusReport` | 센서 (프록시 경유) | `statusReport`에 기록(1시간 지난 행 삭제), `SensorStatus`의 최종 보고 시각·IP·감지 수 갱신, 해당 센서의 보고 주기(`ReportInt`)와 최소 RSSI(`PowerMin`)를 응답 |
| `POST /StatusMessage` | 센서 (프록시 경유) | 로그만 남기고 `ok` 응답 |
| `GET /StationLayoutInfo` | collector | `SENSOR` 테이블의 (센서 ID, 센서 유형, 역 ID) 목록 |
| `GET /StationIdNameList` | collector | `STATION` 테이블의 (역 ID, 역 이름) 목록 |

`/StatusReport` 응답을 통해 DB의 `SensorStatus` 값으로 센서의 보고 주기와 감도 임계값을 원격 조정하는 구조이다.

## 4. 저장소와 확인이 필요한 사항

### 4.1 DB 테이블

| DB | 테이블 | 쓰는 쪽 | 내용 |
|---|---|---|---|
| metro_istanbul | `SENSOR`, `STATION` | (외부 관리) | 센서-역 매핑, 역 이름. api-server와 analyzer가 읽음 |
| metro_istanbul | `SensorStatus`, `statusReport` | api-server | 센서 설정·상태, 최근 1시간 상태 보고 |
| metro_istanbul | `global_dev_tbl` | analyzer | 단말의 당일 상태. 일 단위 파티션, 약 3일 보관 |
| metro_istanbul | `station_stats_hourly`, `flows_stats_hourly` | analyzer | 역별 방문, 역 간 이동. 일 단위 파티션 |
| metro_istanbul | `station_stats_monthly`, `flows_stats_monthly` | analyzer | 월간 합계 |
| ISTB1 | `ISTB2` | analyzer | 단말 감지 원본 로그 |

### 4.2 코드와 설정의 불일치

1. **센서 유형 값 불일치.** api-server는 `SENSOR.SensorType`의 `T`/`P`를 그대로 내려주고 collector의 `ConsumerActor`도 `P`/`T`로 분기한다. 그러나 `DoubleRedisHandler`는 `gate`/`platform`만 처리하고 그 외에는 `false`를 반환하여, `topic-analyzer-trial`로 나가는 레코드가 없는 상태였다. 2026-12-18에 `T`(게이트)/`P`(플랫폼) 기준으로 수정했다(**해결됨**, 빌드와 실행 검증은 하지 않음). Redis 키 접두어(`gate##`, `platform##`)는 그대로 유지했다.
2. **시각 보정이 여러 곳에 분산.** http-receiver(`timezone_delta`), collector(`adjust_sensor_time_delta`, `debug_timezone_delta`), analyzer·api-server(`timezone_delta`)가 각각 서버 로컬 시각에 시간을 더하는 방식이다. 저장소의 값(-6, 0, -6, 0, -6)은 한국 개발 장비 기준으로 보이며, 서버 시간대가 바뀌면 모두 다시 맞춰야 한다. 특히 collector의 30분 필터는 이 값이 어긋나면 로그 경로 레코드를 전부 버린다.
3. **설정 대상이 서로 다름.** 저장소의 기본 설정에서 http-receiver와 collector는 `192.168.0.181:3306`의 DB를, analyzer와 api-server는 `211.43.12.68:3307`의 DB를 가리킨다. http-receiver와 collector는 현재 활성 코드에서 DB를 사용하지 않으므로 동작에는 영향이 없다.
4. **http-receiver의 미사용 코드.** `wifi.data.controller.js` 1,843줄 중 약 280줄만 이 시스템의 코드이고, 나머지는 다른 프로젝트(PacketCyber)의 조회 함수로 라우터에 연결되어 있지 않다.
5. **설정 파일에 DB 계정 비밀번호가 평문으로 포함되어 있다.** 저장소를 공유하기 전에 분리가 필요하다.

### 4.3 시스템 전체 실행 절차

아래 순서는 각 프로그램이 시작할 때 필요로 하는 것에서 정해진다. 코드와 설정을 근거로 정리한 것이며 실제로 실행해 확인하지는 않았다.

| 순서 | 시작하거나 준비할 것 | 이유 |
|---|---|---|
| 1 | Kafka A(:9092)와 `topic-wifi-data-trial`, Kafka B(:9093)와 `topic-analyzer-trial`, `topic-device-log-trial` | 소비하는 액터마다 `KafkaConsumer`를 하나씩 가지므로, 모든 액터가 일을 받으려면 토픽의 파티션 수가 액터 풀 크기(각각 10, 10, 5) 이상이어야 한다 |
| 2 | Redis(localhost) | collector의 중복 판정에 사용한다 |
| 3 | MySQL/MariaDB: `metro_istanbul`의 `SENSOR`, `STATION`, `SensorStatus`, `statusReport`, `ISTB1`의 `ISTB2` | 이 테이블들은 어느 프로그램도 생성하지 않는다. 통계 테이블은 analyzer가 생성한다 |
| 4 | api-server(:9000) | collector는 센서-역 매핑이 없는 동안 모든 메시지를 버린다 |
| 5 | collector-stations | 1, 2, 4가 필요하다 |
| 6 | analyzer | 1, 3이 필요하다. 시작 시점에 collector에 의존하지 않는다 |
| 7 | http-receiver(:8080) | 뒤 단계가 준비된 뒤에 센서 이벤트를 받도록 마지막에 시작한다 |

analyzer README의 토픽 생성 명령은 `topic-analyzer-trial`을 파티션 5개, `topic-device-log-trial`을 파티션 3개로 만든다. 이 값으로는 `ConsumerActor` 10개 중 5개, `LogProcessActor` 5개 중 3개만 파티션을 배정받는다.

입구에 보내는 시험 요청은 다음과 같다.

```bash
curl -X POST http://localhost:8080/EventReceiver -H 'Content-Type: application/json' -d '{"SSID":"2804","EVENTS":[{"MAC":"AA:BB:CC:DD:EE:FF","RSSI":-59,"DSSTATUS":1}],"version":"S200-S"}'
```

- 센서 ID(`SSID`)가 `SENSOR` 테이블에 있어야 한다. 없으면 collector가 메시지를 버린다.
- 로그 경로: 센서 종별이 `P` 또는 `T`이면 약 5초 안에 `ISTB1.ISTB2`에 레코드가 들어간다.
- 통계 경로: 같은 MAC을 같은 역의 `T` 센서와 `P` 센서가 5분 안에 각각 보고해야 한다. 두 번째 요청에서 `station_stats_hourly`가 증가한다.
- 4.2절의 시간 보정 값이 서버 시간대와 맞지 않으면 로그 경로의 레코드가 모두 버려진다.

## 5. 이 프로젝트 상세: http-receiver

http-receiver는 센서가 접속하는 유일한 주소이다. 단말 감지 이벤트는 Kafka A에 적재하고, 상태 관련 요청은 api-server로 전달한다. 자체적으로 데이터를 저장하거나 가공하지 않는다.

### 5.1 소스 구성

| 파일 | 역할 |
|---|---|
| `wifi_receiver.js` | 진입점. Express 설정, CORS 헤더, 프록시 등록, 종료 처리 |
| `router.js` | 경로와 컨트롤러 함수 연결 |
| `controller/wifi.data.controller.js` | 요청 처리 함수. 이 시스템에서 사용하는 부분은 앞쪽 약 280줄 |
| `model/kafka-producer.js` | Kafka 프로듀서(`kafka-node`의 `HighLevelProducer`). 브로커에 직접 접속, `requireAcks: 1`, 순환 파티셔너 |
| `model/mysql-model.js` | MySQL 커넥션 풀. 활성 경로에서는 사용하지 않음 |
| `model/logger.js` | winston 로거. `log/main-YYYY-MM-DD.log`로 일 단위 회전(15개 보관), 처리되지 않은 예외는 `exceptions.log` |
| `config/config.js`, `config/config.toml` | 설정 로더와 설정 파일 |

### 5.2 엔드포인트

| 경로 | 처리 | 동작 |
|---|---|---|
| `POST /EventReceiver` | `postEventReceiverMetroBus` | 본문의 `SSID`, `EVENTS`, `version`을 읽어 Kafka에 적재 |
| `POST /SensorDevicesReceiver` | `postSensorDevicesReceiver` | `id`, `pass`, `devices`를 로그에 남기고 `ok`/`invalid` 응답. 저장하지 않음 |
| `/StatusReport`, `/StatusMessage`, `/StationLayoutInfo` | 프록시 | `http_proxy_host:http_proxy_port`(api-server)로 그대로 전달 |
| `GET /` , `GET /*` | — | 고정 문자열 응답 |

프록시는 라우터보다 먼저 등록되어 있으므로 위 세 경로는 컨트롤러에 도달하지 않는다.

### 5.3 `/EventReceiver` 처리 순서

1. JSON 본문에서 `SSID`를 센서 ID로, `EVENTS`를 단말 목록으로, `version`을 센서 버전으로 읽는다. 필드 이름이 대문자인 점에 유의한다(컨트롤러 상단 주석의 `sensorID`/`events` 표기는 실제 코드와 다르다).
2. 서버 현재 시각에 `server_options.timezone_delta` 시간을 더해 `datetime`(epoch ms 문자열)을 만든다.
3. `{sensorID, datetime, events, version}`을 JSON 문자열로 만들어 `kafka_options.topic`에 전송한다.
4. Kafka 전송 완료를 기다리지 않고 `{status: 'ok'}`를 응답한다. 전송 실패는 로그에만 남는다.

`EVENTS`의 각 항목은 collector가 `{MAC, RSSI, DSSTATUS}` 형태로 해석한다. http-receiver는 이 내용을 검사하지 않고 그대로 전달한다.

같은 파일의 `postEventReceiver`는 이전 센서 형식(폼 인코딩, `sensorID`/`password`/`events` 문자열, `type: "dev_event"`)용 함수이며 라우터에서 주석 처리되어 있다.

### 5.4 설정 (`config/config.toml`)

| 섹션 | 항목 | 의미 |
|---|---|---|
| `http_options` | `http_port` | 수신 포트(저장소 값 8080) |
| `http_options` | `http_proxy_host`, `http_proxy_port` | api-server 주소(저장소 값 localhost:9000) |
| `kafka_options` | `server_ip`, `server_port`, `topic` | Kafka A 브로커와 토픽(`topic-wifi-data-trial`) |
| `server_options` | `timezone_delta` | 서버 시각에 더할 시간. 서버가 UTC이면 3, 한국 개발 장비이면 -6 |
| `zookeeper_options`, `mysql_options`, `sensor_config` | — | 읽기는 하지만 활성 경로에서 사용하지 않음 |

설정 파일은 실행 시점의 작업 디렉토리 기준 `config/config.toml`에서 읽으므로 반드시 프로젝트 루트에서 실행해야 한다. `config-local.toml`, `config-remote.toml`은 교체용 예시이다.

### 5.5 실행

```bash
npm install
```

```bash
node wifi_receiver.js
```

### 5.6 주의 사항

1. `package.json`의 `main`과 `start` 스크립트는 `wifi_recevier.js`(오타)를 가리킨다. 실제 파일은 `wifi_receiver.js`이므로 `npm start`는 실패한다.
2. `scripts/init-wifi-receiver.sh`(upstart + forever)의 `APP_NAME`은 `cq-server.js`로, 다른 프로젝트의 값이 남아 있다.
3. `config-remote.toml`은 zookeeper 포트가 9092, kafka 포트가 2181로 서로 바뀌어 적혀 있다.
4. 요청 인증과 입력 검증이 없다. `SSID`나 `EVENTS`가 없는 요청도 Kafka에 적재되며, collector 단계에서 버려진다.
5. `uncaughtException`을 로그만 남기고 계속 실행하도록 처리하고 있어, 예외 후에도 프로세스가 종료되지 않는다.
6. 컨트롤러 파일의 나머지 약 1,560줄은 다른 프로젝트(PacketCyber)의 조회 함수이며 어디에서도 호출되지 않는다.

### 5.7 데이터 형식

**센서의 요청** (`POST /EventReceiver`, JSON 본문):

```json
{ "SSID": "2804", "EVENTS": [ { "MAC": "AA:BB:CC:DD:EE:FF", "RSSI": -59, "DSSTATUS": 1 } ], "version": "S200-S" }
```

**`topic-wifi-data-trial`에 적재하는 메시지** (요청 하나에 메시지 하나, 값은 JSON 문자열):

```json
{ "sensorID": "2804", "datetime": "1535964225000", "events": [ { "MAC": "AA:BB:CC:DD:EE:FF", "RSSI": -59, "DSSTATUS": 1 } ], "version": "S200-S" }
```

| 요청 필드 | 메시지 필드 | 처리 |
|---|---|---|
| `SSID` | `sensorID` | 그대로 복사 |
| `EVENTS` | `events` | 내용을 검사하지 않고 그대로 전달 |
| `version` | `version` | 그대로 복사 |
| — | `datetime` | 추가: 서버 시각 + `timezone_delta`시간, epoch 밀리초 문자열 |

JSON, 텍스트, URL 인코딩 폼의 본문 파서가 모두 등록되어 있어, 이전의 폼 인코딩 센서 형식도 수신할 수 있다.
