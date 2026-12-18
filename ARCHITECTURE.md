# Istanbul Metrobus Wi-Fi Passenger-Flow Analysis System — Architecture and Data Flow

한국어: [ARCHITECTURE-ko.md](ARCHITECTURE-ko.md)

![System overview](docs/images/architecture.svg)

- Reader: myself, the developer of this system. This is a record for understanding again later what I implemented in 2018
- Purpose: to understand the responsibility boundaries of the four programs and how data flows between them
- Level: design level (components, interfaces, processing rules). For configuration values and code details, see each project's source
- Layout: sections 1–4 describe the whole system (identical to `ARCHITECTURE.md` in the parent directory); section 5 describes the project in this directory (`http-receiver`) in detail
- Basis: written by reading the source code and configuration files as of 2026-12-18. Nothing here was confirmed by running the programs

## Project background

This project was developed as a PoC/trial and was never used commercially. The Wi-Fi data that the sensors collected from nearby smartphones covered fewer than half of the smartphones actually present. The algorithm that computes visits and flows was useful, but the Wi-Fi sensors could not collect data at a sufficient and valid level.

The project was first started in Java, in a hurry. Later, when there was more time, it was developed again in Scala. For that reason some Java-style code remains in the Scala sources as a legacy: `null` checks, exception handling with `try`/`catch`, and imperative JDBC code. The parts added later, such as JSON decoding into `Either` and message fields declared as `Option`, are closer to idiomatic Scala.

## 1. Summary

The system collects the devices (MAC addresses) detected by Wi-Fi sensors installed at Metrobus stations, computes the number of visitors per station per hour and the number of movements between stations, and stores the results in a database. Data flows in one direction: `sensor → http-receiver → Kafka → collector → Kafka → analyzer → DB`.

Two things found in the code differ from the earlier understanding.

1. **The api-server is not a result-query API for a web UI.** It is an internal support server that receives sensor status reports (`/StatusReport`, `/StatusMessage`) and provides the sensor-to-station mapping to the collector (`/StationLayoutInfo`, `/StationIdNameList`). It has no endpoint that reads the statistics tables. The web UI is presumably a different program, not among these four projects, that reads the database directly.
2. **The collector's statistics-path filter compared the sensor type against `gate`/`platform`.** The `SENSOR` table in the database uses `T`/`P`, so no data reached the statistics path. This was changed to `T`/`P` on 2026-12-18 (section 4.2).

## 2. Overall structure

```
 Wi-Fi sensor
   │ HTTP POST
   ▼
┌──────────────────────┐   /StatusReport, /StatusMessage,      ┌──────────────────────┐
│ http-receiver        │   /StationLayoutInfo (proxy)          │ api-server           │
│ Node.js/Express :8080│ ────────────────────────────────────▶ │ Akka HTTP :9000      │
└──────────┬───────────┘                                       └───┬──────────────▲───┘
           │ /EventReceiver                                        │ read/write   │ mapping query
           ▼                                                       ▼              │ every 10 min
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
 global_dev_tbl               ISTB2 (raw device-detection log)
 station_stats_hourly/monthly
 flows_stats_hourly/monthly
```

| Program | Technology | Input | Output | Responsibility |
|---|---|---|---|---|
| http-receiver | Node.js, Express, kafka-node | Sensor HTTP POST | Kafka A | Entry point for sensors. Attaches the receive time and produces to Kafka; forwards status-related requests to the api-server |
| collector-stations | Scala, Akka, Redis (Jedis) | Kafka A, api-server | Kafka B (2 topics) | Splits per-sensor batch messages into per-device records, attaches station information, removes duplicates |
| analyzer | Scala, Akka, Quartz, HikariCP | Kafka B | MySQL/MariaDB | Computes visit and flow statistics, stores the raw log, manages table partitions, runs the monthly aggregation |
| api-server | Scala, Akka HTTP | HTTP | MySQL/MariaDB | Records sensor status and replies with sensor settings; provides the sensor-to-station mapping |

The Kafka brokers are separated into one for collection (A, port 9092) and one for analysis (B, port 9093). The collector and the analyzer prevent duplicate instances with file locks on `/tmp/lock_collector` and `/tmp/lock_analyzer` respectively.

## 3. Data flow

### 3.1 Sensor → http-receiver → Kafka A

A sensor sends JSON with `POST /EventReceiver`. The http-receiver reads `SSID` (sensor ID), `EVENTS` (device list) and `version` from the body, produces the following to `topic-wifi-data-trial`, and immediately replies `{status: 'ok'}` regardless of the Kafka send result.

```json
{ "sensorID": "2804", "datetime": "<receive time, epoch ms>", "events": [ { "MAC": "...", "RSSI": -59, "DSSTATUS": 1 } ], "version": "S200-S" }
```

`datetime` is not a time sent by the sensor; it is the server receive time plus `timezone_delta` hours. Every later stage treats this value as local time. No authentication or input validation is performed.

### 3.2 collector: split, enrich, de-duplicate

`ConsumerActor` (10 instances in the same consumer group) reads each message and splits it into one `DeviceRecord` per device. Using the mapping refreshed from the api-server every 10 minutes, it looks up the sensor type, station ID and station name from the sensor ID and attaches them. Messages from sensors not in the mapping, and messages whose version is not `S200-S`, are discarded.

```json
{ "sensorID": "2804", "sensorType": "P", "stationID": "28", "stationName": "Florya", "deviceID": "<MAC or hash>", "power": -20, "dsStatus": 1, "datetime": "2018-09-03 11:43:45" }
```

The split records leave through two paths.

| Path | Actors | Condition to pass | Target topic |
|---|---|---|---|
| Statistics path | `ProducerActor` + `DoubleRedisHandler` | The same device is detected at the same station by both a gate sensor and a platform sensor within 5 minutes; only the second detection is sent | `topic-analyzer-trial` |
| Log path | `StationPassengerCounterActor` → `PassengerCountAggregateActor` | The sensor type is `P` or `T`, the record is less than 30 minutes old, and the station–device pair is seen for the first time within 10 seconds (Redis) and within the current 30-second aggregation window (memory) | `topic-device-log-trial` |

The statistics-path condition exists to exclude devices that merely pass by a station and to count only devices that actually entered it. The Redis keys have the forms `gate##station#device`, `platform##station#device` and `p_count##station#device`.

### 3.3 analyzer: statistics and log storage

**Statistics path (`ConsumerActor` ×10).** `global_dev_tbl` keeps each device's state for the day (last station, last detection time). Every incoming record is handled by the following rules.

| Device state for the day | Action |
|---|---|
| No record today | Register the device; visit +1 for that station in that hour |
| Same station, more than 30 minutes since the last detection | Visit +1 for that station; update the last detection time |
| Same station, within 30 minutes | Nothing |
| Different station | Visit +1 for the new station; flow +1 (previous station → new station); update the device's station and time |

Visits are recorded in `station_stats_hourly` and flows in `flows_stats_hourly`. Both tables have one row per day with columns `hour_00` to `hour_23`, and the column for the hour is incremented by one.

**Log path (`LogProcessActor` ×5).** Records are buffered in memory and bulk-inserted into `ISTB1.ISTB2` as (sensor ID, device, RSSI, time) when 1,000 records have accumulated or 5 seconds have passed.

**Scheduled jobs.**

- Every hour (`DailyScheduleActor`): creates today's and tomorrow's daily partitions for the three tables, and pre-inserts zero-filled rows into the statistics tables based on the `STATION` list. For `global_dev_tbl` it drops partitions that are 3–4 days old.
- Monthly aggregation (`MonthlyJob`, Quartz): sums last month's hourly statistics and stores them in `station_stats_monthly` and `flows_stats_monthly`. The trigger is currently set to a 5-minute test schedule; the trigger for the 1st of each month is commented out.

### 3.4 api-server and the sensor status path

Sensors also send status reports to the http-receiver's address, and the http-receiver proxies them to the api-server (port 9000).

| Endpoint | Caller | Behavior |
|---|---|---|
| `POST /StatusReport` | Sensor (via proxy) | Writes to `statusReport` (deleting rows older than one hour), updates the last report time, IP and detection count in `SensorStatus`, and replies with that sensor's reporting interval (`ReportInt`) and minimum RSSI (`PowerMin`) |
| `POST /StatusMessage` | Sensor (via proxy) | Only logs the body and replies `ok` |
| `GET /StationLayoutInfo` | collector | List of (sensor ID, sensor type, station ID) from the `SENSOR` table |
| `GET /StationIdNameList` | collector | List of (station ID, station name) from the `STATION` table |

Through the `/StatusReport` reply, the values in the `SensorStatus` table remotely control each sensor's reporting interval and sensitivity threshold.

## 4. Storage and points to verify

### 4.1 Database tables

| DB | Table | Written by | Content |
|---|---|---|---|
| metro_istanbul | `SENSOR`, `STATION` | (managed externally) | Sensor-to-station mapping, station names. Read by the api-server and the analyzer |
| metro_istanbul | `SensorStatus`, `statusReport` | api-server | Sensor settings and status; status reports of the last hour |
| metro_istanbul | `global_dev_tbl` | analyzer | Each device's state for the day. Daily partitions, kept for about 3 days |
| metro_istanbul | `station_stats_hourly`, `flows_stats_hourly` | analyzer | Visits per station, flows between stations. Daily partitions |
| metro_istanbul | `station_stats_monthly`, `flows_stats_monthly` | analyzer | Monthly totals |
| ISTB1 | `ISTB2` | analyzer | Raw device-detection log |

### 4.2 Inconsistencies between code and configuration

1. **Sensor type values did not match.** The api-server returns `T`/`P` from `SENSOR.SensorType` as they are, and the collector's `ConsumerActor` also branches on `P`/`T`. However, `DoubleRedisHandler` handled only `gate`/`platform` and returned `false` for anything else, so no record left for `topic-analyzer-trial`. It was changed to `T` (gate) / `P` (platform) on 2026-12-18 (**resolved**; not built or run). The Redis key prefixes (`gate##`, `platform##`) were left unchanged.
2. **Time correction is scattered across several places.** The http-receiver (`timezone_delta`), the collector (`adjust_sensor_time_delta`, `debug_timezone_delta`), and the analyzer and api-server (`timezone_delta`) each add hours to the server's local time. The values in the repository (-6, 0, -6, 0, -6) appear to be for a development machine in Korea; if the server time zone changes, all of them must be adjusted again. In particular, the collector's 30-minute filter discards every log-path record when this value is off.
3. **The configurations point at different targets.** In the repository defaults, the http-receiver and the collector point at the database on `192.168.0.181:3306`, while the analyzer and the api-server point at `211.43.12.68:3307`. The http-receiver and the collector do not use the database in the active code, so this does not affect behavior.
4. **Unused code in the http-receiver.** Of the 1,843 lines in `wifi.data.controller.js`, only about 280 belong to this system; the rest are query functions from another project (PacketCyber) that are not wired to the router.
5. **The configuration files contain database account passwords in plain text.** They need to be separated out before the repository is shared.

### 4.3 Running the whole system

The order below follows from what each program needs when it starts. It is derived from the code and configuration and has not been run.

| Step | What to start or prepare | Reason |
|---|---|---|
| 1 | Kafka A (:9092) with `topic-wifi-data-trial`; Kafka B (:9093) with `topic-analyzer-trial` and `topic-device-log-trial` | Every consuming actor owns one `KafkaConsumer`, so a topic needs at least as many partitions as its actor pool (10, 10 and 5 respectively) for every actor to receive work |
| 2 | Redis (localhost) | Duplicate detection in the collector |
| 3 | MySQL/MariaDB: `SENSOR`, `STATION`, `SensorStatus`, `statusReport` in `metro_istanbul`; `ISTB2` in `ISTB1` | No program creates these tables. The statistics tables are created by the analyzer |
| 4 | api-server (:9000) | The collector discards every message while it has no sensor-to-station mapping |
| 5 | collector-stations | Needs steps 1, 2 and 4 |
| 6 | analyzer | Needs steps 1 and 3. It does not depend on the collector at start-up |
| 7 | http-receiver (:8080) | Started last, so that sensor events are accepted only when the later stages are ready |

The topic-creation commands in the analyzer README create `topic-analyzer-trial` with 5 partitions and `topic-device-log-trial` with 3. With those values only 5 of the 10 `ConsumerActor`s and 3 of the 5 `LogProcessActor`s are assigned a partition.

A test request to the entry point looks like this.

```bash
curl -X POST http://localhost:8080/EventReceiver -H 'Content-Type: application/json' -d '{"SSID":"2804","EVENTS":[{"MAC":"AA:BB:CC:DD:EE:FF","RSSI":-59,"DSSTATUS":1}],"version":"S200-S"}'
```

- The sensor ID (`SSID`) must exist in the `SENSOR` table; otherwise the collector discards the message.
- Log path: if the sensor type is `P` or `T`, the record is inserted into `ISTB1.ISTB2` within about 5 seconds.
- Statistics path: the same MAC must be reported by a `T` sensor and a `P` sensor of the same station within 5 minutes. The second request then increases `station_stats_hourly`.
- If the time corrections in section 4.2 do not match the server time zone, the log path discards every record.

## 5. This project in detail: http-receiver

The http-receiver is the only address the sensors connect to. It produces device-detection events to Kafka A and forwards status-related requests to the api-server. It does not store or transform data itself.

### 5.1 Source layout

| File | Role |
|---|---|
| `wifi_receiver.js` | Entry point. Express setup, CORS headers, proxy registration, shutdown handling |
| `router.js` | Connects paths to controller functions |
| `controller/wifi.data.controller.js` | Request handlers. Only about the first 280 lines are used by this system |
| `model/kafka-producer.js` | Kafka producer (`HighLevelProducer` of `kafka-node`). Connects directly to the broker, `requireAcks: 1`, cyclic partitioner |
| `model/mysql-model.js` | MySQL connection pool. Not used by the active routes |
| `model/logger.js` | winston logger. Rotates daily to `log/main-YYYY-MM-DD.log` (15 files kept); unhandled exceptions go to `exceptions.log` |
| `config/config.js`, `config/config.toml` | Configuration loader and configuration file |

### 5.2 Endpoints

| Path | Handler | Behavior |
|---|---|---|
| `POST /EventReceiver` | `postEventReceiverMetroBus` | Reads `SSID`, `EVENTS`, `version` from the body and produces to Kafka |
| `POST /SensorDevicesReceiver` | `postSensorDevicesReceiver` | Logs `id`, `pass`, `devices` and replies `ok`/`invalid`. Nothing is stored |
| `/StatusReport`, `/StatusMessage`, `/StationLayoutInfo` | Proxy | Forwarded unchanged to `http_proxy_host:http_proxy_port` (the api-server) |
| `GET /`, `GET /*` | — | Fixed string reply |

The proxies are registered before the router, so the three paths above never reach the controller.

### 5.3 Processing order of `/EventReceiver`

1. Read `SSID` as the sensor ID, `EVENTS` as the device list and `version` as the sensor version from the JSON body. Note that the field names are upper case (the `sensorID`/`events` notation in the comment at the top of the controller differs from the actual code).
2. Add `server_options.timezone_delta` hours to the current server time to build `datetime` (an epoch-ms string).
3. Serialize `{sensorID, datetime, events, version}` as a JSON string and send it to `kafka_options.topic`.
4. Reply `{status: 'ok'}` without waiting for the Kafka send to finish. A failed send is only logged.

The collector interprets each item of `EVENTS` as `{MAC, RSSI, DSSTATUS}`. The http-receiver passes this content through without inspecting it.

`postEventReceiver` in the same file is the handler for the earlier sensor format (form-encoded, `sensorID`/`password`/`events` string, `type: "dev_event"`) and is commented out in the router.

### 5.4 Configuration (`config/config.toml`)

| Section | Key | Meaning |
|---|---|---|
| `http_options` | `http_port` | Listening port (8080 in the repository) |
| `http_options` | `http_proxy_host`, `http_proxy_port` | api-server address (localhost:9000 in the repository) |
| `kafka_options` | `server_ip`, `server_port`, `topic` | Kafka A broker and topic (`topic-wifi-data-trial`) |
| `server_options` | `timezone_delta` | Hours added to the server time. 3 on a UTC server, -6 on a development machine in Korea |
| `zookeeper_options`, `mysql_options`, `sensor_config` | — | Loaded but not used by the active routes |

The configuration file is read from `config/config.toml` relative to the working directory at start-up, so the server must be started from the project root. `config-local.toml` and `config-remote.toml` are sample alternatives.

### 5.5 Running

```bash
npm install
```

```bash
node wifi_receiver.js
```

### 5.6 Points to note

1. `main` and the `start` script in `package.json` point to `wifi_recevier.js` (typo). The actual file is `wifi_receiver.js`, so `npm start` fails.
2. `APP_NAME` in `scripts/init-wifi-receiver.sh` (upstart + forever) is `cq-server.js`, a value left over from another project.
3. In `config-remote.toml` the zookeeper port is 9092 and the kafka port is 2181; the two are swapped.
4. There is no request authentication or input validation. Requests without `SSID` or `EVENTS` are also produced to Kafka and discarded at the collector stage.
5. `uncaughtException` is handled by logging and continuing, so the process does not exit after an exception.
6. The remaining ~1,560 lines of the controller file are query functions from another project (PacketCyber) and are not called from anywhere.

### 5.7 Data formats

**Request from a sensor** (`POST /EventReceiver`, JSON body):

```json
{ "SSID": "2804", "EVENTS": [ { "MAC": "AA:BB:CC:DD:EE:FF", "RSSI": -59, "DSSTATUS": 1 } ], "version": "S200-S" }
```

**Message produced to `topic-wifi-data-trial`** (one message per request, value is a JSON string):

```json
{ "sensorID": "2804", "datetime": "1535964225000", "events": [ { "MAC": "AA:BB:CC:DD:EE:FF", "RSSI": -59, "DSSTATUS": 1 } ], "version": "S200-S" }
```

| Request field | Message field | Handling |
|---|---|---|
| `SSID` | `sensorID` | Copied |
| `EVENTS` | `events` | Passed through without inspection |
| `version` | `version` | Copied |
| — | `datetime` | Added: server time + `timezone_delta` hours, epoch milliseconds as a string |

The body parsers for JSON, text and URL-encoded forms are all registered, so the earlier form-encoded sensor format can also be received.
