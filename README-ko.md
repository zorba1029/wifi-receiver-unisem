# http-receiver

![시스템 전체 아키텍처](docs/images/architecture-ko.svg)

*시스템 전체 아키텍처 — 이 프로젝트를 강조 표시했다.*

이스탄불 메트로버스 WiFi 승객 흐름 분석 시스템의 HTTP 수신 창구이다. WiFi 센서가 보내는 단말 감지 이벤트를 받아 서버 수신 시각을 붙인 뒤 Kafka에 적재하고, 센서 상태 관련 요청은 api-server로 프록시한다.

English: [README.md](README.md)

> **프로젝트 상태.** 이 시스템은 PoC/Trial 목적으로 개발되었으며 상용으로 사용되지는 않았다. WiFi 센서가 감지한 단말 수가 실제 스마트폰 수의 1/2에도 미치지 못했기 때문이다. 분석 알고리즘은 유용했으나 센서가 충분하고 유효한 수준의 데이터를 수집하지 못했다.

## 이 프로젝트의 의미

상용화에는 이르지 못했지만, 이 프로젝트는 개발자로서 나에게 매우 의미 있는 작업이었다. **동시성 모델로서의 액터(Akka)**, **함수형 프로그래밍(Scala)**, **Kafka를 사용한 분산 데이터 처리**라는 세 가지를 바탕으로, 4개의 프로그램으로 이루어진 하나의 시스템 전체를 처음부터 끝까지 혼자서 설계하고 구현했기 때문이다.

### 프로세스 안의 동시성: 액터

Scala로 작성한 세 프로그램에서는 책임 하나하나를 액터 클래스로 나누어 설계하고 구현했다. 액터는 자신의 상태를 혼자 소유하고 다른 액터와는 메시지로만 통신하므로, 잠금 없이 동시성을 다룰 수 있다.

여기에 더해 일부 컨슈머는 같은 액터를 여러 개 동시에 생성하여 실행한다. collector의 `ConsumerActor` 10개, analyzer의 `ConsumerActor` 10개와 `LogProcessActor` 5개가 그렇다. 각 액터는 자신만의 Kafka 컨슈머를 하나씩 가지고 같은 컨슈머 그룹에 속하므로, Kafka가 토픽의 파티션을 액터들에게 나누어 주고 액터들은 서로 간섭 없이 병렬로 처리한다.

### 프로세스 사이의 동시성: Kafka

같은 생각을 프로그램 사이로 넓혔다. 주 데이터 경로의 프로그램들은 서로를 직접 호출하지 않는다. 앞 단계는 토픽에 메시지를 남기고, 뒤 단계는 그 토픽을 읽는 것으로만 협력한다. 그래서 각 프로그램은 따로 실행하고, 따로 멈추고, 따로 늘릴 수 있다. 여러 애플리케이션이 Kafka를 사이에 두고 함께 일하는 모습은, 마치 하나의 액터 시스템 안에서 액터들이 동작하는 것과 같다.

### 액터 모델과 Kafka 모델의 유사성

이 시스템을 만들면서, 우연하게도 액터 모델과 Kafka 모델이 매우 비슷하다는 것을 알게 되었다.

| 액터 모델 (Akka) | Kafka 모델 |
|---|---|
| 액터 | 애플리케이션(컨슈머) |
| 메일박스 | 토픽의 파티션 |
| 메시지 | 레코드 |
| 같은 액터 여러 개를 묶은 라우터 풀 | 컨슈머 그룹 |
| 액터는 메시지를 한 번에 하나씩 처리한다 | 한 파티션은 그룹 안의 한 컨슈머만 순서대로 읽는다 |
| 상태를 공유하지 않고 메시지로만 통신한다 | 프로그램끼리 직접 호출하지 않고 토픽으로만 통신한다 |
| 보내는 쪽은 받는 액터가 어디에 있는지 몰라도 된다 | 프로듀서는 누가, 몇 개의 프로그램이 읽는지 몰라도 된다 |

두 모델이 닮은 것은 둘 다 "상태를 공유하지 않고, 비동기 메시지로만 협력한다"는 같은 원리 위에 서 있기 때문일 것이다. 차이도 있다. 액터의 메일박스는 한 프로세스의 메모리 안에 있고 읽으면 사라지지만, Kafka의 토픽은 디스크에 남는 로그여서 다시 읽을 수 있고 프로세스와 장비의 경계를 넘는다. 다시 말해 Kafka는 액터 모델의 생각을 프로세스 밖, 시스템 전체로 넓혀 준다.

나는 Kafka를 이용한 프로그램이 개발자의 프로그래밍 패러다임을 바꾸는 매우 큰 구조적·설계적 변화라고 생각한다. 프로그램을 함수 호출과 요청-응답으로 엮던 방식에서, 메시지의 흐름을 가운데 두고 독립된 프로그램들이 협력하는 방식으로 설계의 출발점이 바뀌기 때문이다. 이 프로젝트는 그 변화를 액터와 Kafka 양쪽에서 직접 설계하고 구현해 본 기록이다.

### 이 프로젝트에서는

이 프로그램은 Node.js로 작성되어 액터를 사용하지 않는다. 그러나 시스템 전체에서 보면, 바깥 세계의 요청(센서의 HTTP 호출)을 메시지로 바꾸어 첫 번째 토픽에 넣는 입구이다. 이 지점을 지나면 모든 처리가 메시지의 흐름으로 이어지며, 이 프로그램은 뒤에 어떤 프로그램이 몇 개 있는지, 지금 실행 중인지를 알 필요가 없다.

## 파이프라인에서의 위치

![시스템에서 이 프로젝트의 위치](docs/images/position-ko.svg)

```
WiFi 센서 ──HTTP──▶ http-receiver ──▶ Kafka (topic-wifi-data-trial) ──▶ collector-stations ──▶ Kafka ──▶ analyzer ──▶ DB
                         │
                         └─ 프록시 ──▶ api-server (/StatusReport, /StatusMessage, /StationLayoutInfo)
```

센서가 접속하는 유일한 주소이다. 데이터를 저장하지 않으며 이벤트 내용을 가공하지 않는다.

### 전체 프로젝트 리스트

이 시스템은 아래와 같이 4개의 프로젝트로 구성되어 있다.

| 순서 | 프로젝트 | 기술 | 역할 | GitHub |
|---|---|---|---|---|
| 1 | **http-receiver** (이 프로젝트) | Node.js · Express | 센서 이벤트를 HTTP로 수신하여 Kafka에 적재 | [zorba1029/wifi-receiver-unisem](https://github.com/zorba1029/wifi-receiver-unisem) |
| 2 | collector-stations | Scala · Akka · Redis | 레코드를 분해·보강·중복 제거하여 다시 Kafka에 적재 | [zorba1029/wifi-collector-unisem](https://github.com/zorba1029/wifi-collector-unisem) |
| 3 | analyzer | Scala · Akka · Quartz | 방문·이동 통계를 계산하여 DB에 저장 | [zorba1029/wifi-analyzer-unisem](https://github.com/zorba1029/wifi-analyzer-unisem) |
| 4 | api-server | Scala · Akka HTTP | 센서 상태 보고를 수신하고 센서-역 매핑을 제공 | [zorba1029/wifi-api-server-unisem](https://github.com/zorba1029/wifi-api-server-unisem) |

데이터는 1 → 2 → 3 순서로 흐르며, 4는 센서 상태 보고와 매핑 제공을 맡는 지원 서버이다.

## 기술 스택

Node.js, Express 4, kafka-node 2(`HighLevelProducer`), http-proxy-middleware, winston, TOML 설정.

## 엔드포인트

| 경로 | 동작 |
|---|---|
| `POST /EventReceiver` | JSON 본문의 `SSID`, `EVENTS`, `version`을 읽어 Kafka에 메시지 1건을 적재한다. 즉시 `{"status":"ok"}`를 응답한다. |
| `POST /SensorDevicesReceiver` | `id`, `pass`, `devices`를 로그에 남기고 `ok`/`invalid`를 응답한다. 저장하지 않는다. |
| `/StatusReport`, `/StatusMessage`, `/StationLayoutInfo` | api-server로 그대로 프록시한다. |

`/EventReceiver` 요청 본문(필드 이름은 대문자):

```json
{ "SSID": "2804", "EVENTS": [ { "MAC": "aa:bb:cc:dd:ee:ff", "RSSI": -59, "DSSTATUS": 1 } ], "version": "S200-S" }
```

Kafka에 적재되는 메시지:

```json
{ "sensorID": "2804", "datetime": "1535974425000", "events": [ { "MAC": "aa:bb:cc:dd:ee:ff", "RSSI": -59, "DSSTATUS": 1 } ], "version": "S200-S" }
```

`datetime`은 센서가 보낸 시각이 아니라 서버 수신 시각(epoch ms)에 `timezone_delta` 시간을 더한 값이다. 이후 모든 단계는 이 값을 현지 시각으로 간주한다.

## 설정

설정은 실행 시점의 작업 디렉토리 기준 `config/config.toml`에서 읽으므로, 반드시 프로젝트 루트에서 실행해야 한다.

| 섹션 | 항목 | 의미 |
|---|---|---|
| `http_options` | `http_port` | 수신 포트(저장소 값 8080) |
| `http_options` | `http_proxy_host`, `http_proxy_port` | api-server 주소 |
| `kafka_options` | `server_ip`, `server_port`, `topic` | Kafka 브로커와 출력 토픽 |
| `server_options` | `timezone_delta` | 서버 시각에 더할 시간(UTC 서버는 3, 한국 개발 장비는 -6) |

`zookeeper_options`, `mysql_options`, `sensor_config`는 읽기는 하지만 활성 경로에서 사용하지 않는다. `config-local.toml`, `config-remote.toml`은 교체용 예시이다.

## 실행

```bash
npm install
```

```bash
node wifi_receiver.js
```

로그는 `log/main-YYYY-MM-DD.log`(15개 보관)와 `exceptions.log`에 기록된다.

### 시스템 전체 실행 순서

다음 순서로 시작한다: Kafka A·B와 토픽 → Redis → MySQL/MariaDB와 사전 테이블 → api-server → collector-stations → analyzer → http-receiver. 순서의 이유, 토픽별로 필요한 파티션 수, 시험 요청 예시는 [ARCHITECTURE-ko.md](ARCHITECTURE-ko.md) 4.3절에 있다. 이 순서는 코드를 근거로 정리한 것이며 실행해 확인하지는 않았다.

## 알려진 문제

- `npm start`는 실패한다. `package.json`이 `wifi_recevier.js`(오타)를 가리키며 실제 파일은 `wifi_receiver.js`이다.
- 인증과 입력 검증이 없다. 형식이 잘못된 이벤트도 Kafka에 적재되고 collector 단계에서 버려진다.
- HTTP 응답은 Kafka 전송 확인을 기다리지 않는다. 전송 실패는 로그에만 남는다.
- `scripts/init-wifi-receiver.sh`에 다른 프로젝트의 값(`APP_NAME="cq-server.js"`)이 남아 있다.
- `controller/wifi.data.controller.js`에서 이 시스템의 코드는 앞쪽 약 280줄이며, 나머지는 다른 프로젝트의 미사용 코드이다.
- `config/*.toml`에 DB 비밀번호가 평문으로 들어 있다.

## 더 읽을 문서

[ARCHITECTURE-ko.md](ARCHITECTURE-ko.md): 시스템 전체 구조(1~4절)와 이 프로젝트의 상세(5절). 영문판은 [ARCHITECTURE.md](ARCHITECTURE.md)이다. 4.3절에 시스템 전체 실행 절차, 5.7절에 데이터 형식이 있다.
