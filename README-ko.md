# http-receiver

![시스템 전체 아키텍처](docs/images/architecture-ko.svg)

*시스템 전체 아키텍처 — 이 프로젝트를 강조 표시했다.*

이스탄불 메트로버스 WiFi 승객 흐름 분석 시스템의 HTTP 수신 창구이다. WiFi 센서가 보내는 단말 감지 이벤트를 받아 서버 수신 시각을 붙인 뒤 Kafka에 적재하고, 센서 상태 관련 요청은 api-server로 프록시한다.

English: [README.md](README.md)

> **프로젝트 상태.** 이 시스템은 PoC/Trial 목적으로 개발되었으며 상용으로 사용되지는 않았다. WiFi 센서가 감지한 단말 수가 실제 스마트폰 수의 1/2에도 미치지 못했기 때문이다. 분석 알고리즘은 유용했으나 센서가 충분하고 유효한 수준의 데이터를 수집하지 못했다.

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

## 알려진 문제

- `npm start`는 실패한다. `package.json`이 `wifi_recevier.js`(오타)를 가리키며 실제 파일은 `wifi_receiver.js`이다.
- 인증과 입력 검증이 없다. 형식이 잘못된 이벤트도 Kafka에 적재되고 collector 단계에서 버려진다.
- HTTP 응답은 Kafka 전송 확인을 기다리지 않는다. 전송 실패는 로그에만 남는다.
- `scripts/init-wifi-receiver.sh`에 다른 프로젝트의 값(`APP_NAME="cq-server.js"`)이 남아 있다.
- `controller/wifi.data.controller.js`에서 이 시스템의 코드는 앞쪽 약 280줄이며, 나머지는 다른 프로젝트의 미사용 코드이다.
- `config/*.toml`에 DB 비밀번호가 평문으로 들어 있다.

## 더 읽을 문서

[ARCHITECTURE-ko.md](ARCHITECTURE-ko.md): 시스템 전체 구조(1~4절)와 이 프로젝트의 상세(5절). 영문판은 [ARCHITECTURE.md](ARCHITECTURE.md)이다.
