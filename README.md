# http-receiver

![Overall system architecture](docs/images/architecture.svg)

*Overall system architecture — this project is highlighted.*

HTTP entry point for the Istanbul Metrobus Wi-Fi passenger-flow system. It receives device-detection events from Wi-Fi sensors, stamps them with the server receive time, and produces them to Kafka. Sensor status requests are proxied to the api-server.

한국어: [README-ko.md](README-ko.md)

> **Project status.** This system was built as a PoC/trial and was never used commercially. The Wi-Fi sensors detected fewer than half of the smartphones actually present, so although the analysis algorithm was useful, the sensors could not collect enough valid data.

## Why this project matters

Although it never reached commercial use, this project meant a great deal to me as a developer. Building on three things — **the Actor model (Akka) as a concurrency model**, **functional programming (Scala)**, and **distributed data processing with Kafka** — I designed and implemented an entire system of four programs, from start to finish, entirely on my own.

### Concurrency inside a process: actors

In the three programs written in Scala, I designed and implemented each responsibility as its own actor class. An actor owns its state alone and communicates with other actors only through messages, so concurrency can be handled without locks.

On top of that, some consumers create and run several instances of the same actor at once: 10 `ConsumerActor`s in the collector, and 10 `ConsumerActor`s and 5 `LogProcessActor`s in the analyzer. Each actor owns its own Kafka consumer and belongs to the same consumer group, so Kafka distributes the partitions of the topic among the actors, and the actors process them in parallel without interfering with one another.

### Concurrency between processes: Kafka

I extended the same idea to the space between programs. The programs on the main data path never call each other directly. An earlier stage leaves messages on a topic, and a later stage reads that topic; that is the only way they cooperate. Each program can therefore be started, stopped and scaled on its own. Several applications working together with Kafka between them behave just like actors inside one actor system.

### The similarity between the Actor model and the Kafka model

While building this system I came to notice that, by coincidence, the Actor model and the Kafka model are remarkably alike.

| Actor model (Akka) | Kafka model |
|---|---|
| Actor | Application (consumer) |
| Mailbox | Topic partition |
| Message | Record |
| Router pool of identical actors | Consumer group |
| An actor processes one message at a time | A partition is read in order by one consumer of the group |
| No shared state; communication only by messages | No direct calls between programs; communication only through topics |
| The sender need not know where the receiving actor is | The producer need not know who reads, or how many programs do |

The two models probably resemble each other because both stand on the same principle: share no state, and cooperate only through asynchronous messages. There are differences too. An actor's mailbox lives in the memory of one process and a message is gone once it is read, whereas a Kafka topic is a log kept on disk that can be read again and that crosses process and machine boundaries. In other words, Kafka extends the idea of the Actor model beyond the process, to the whole system.

I believe that programming with Kafka is a very large structural and design change — one that shifts a developer's programming paradigm. The starting point of design moves from wiring programs together with function calls and request–response, to independent programs cooperating around a flow of messages. This project is my record of designing and implementing that change myself, on both the actor side and the Kafka side.

### In this project

This program is written in Node.js and does not use actors. Seen from the whole system, however, it is the entrance that turns requests from the outside world (HTTP calls from the sensors) into messages and puts them on the first topic. Past this point all processing continues as a flow of messages, and this program does not need to know which programs come after it, how many there are, or whether they are running.

## Position in the pipeline

![Position of this project in the system](docs/images/position.svg)

```
Wi-Fi sensor ──HTTP──▶ http-receiver ──▶ Kafka (topic-wifi-data-trial) ──▶ collector-stations ──▶ Kafka ──▶ analyzer ──▶ DB
                            │
                            └─ proxy ──▶ api-server (/StatusReport, /StatusMessage, /StationLayoutInfo)
```

This is the only address the sensors connect to. It stores nothing and does not transform the event payload.

### All projects

The system consists of the following four projects.

| # | Project | Technology | Role | GitHub |
|---|---|---|---|---|
| 1 | **http-receiver** (this project) | Node.js · Express | Receives sensor events over HTTP and produces them to Kafka | [zorba1029/wifi-receiver-unisem](https://github.com/zorba1029/wifi-receiver-unisem) |
| 2 | collector-stations | Scala · Akka · Redis | Splits, enriches and de-duplicates the records, then produces them to Kafka | [zorba1029/wifi-collector-unisem](https://github.com/zorba1029/wifi-collector-unisem) |
| 3 | analyzer | Scala · Akka · Quartz | Computes visit and flow statistics and stores the results in the database | [zorba1029/wifi-analyzer-unisem](https://github.com/zorba1029/wifi-analyzer-unisem) |
| 4 | api-server | Scala · Akka HTTP | Receives sensor status reports and serves the sensor-to-station mapping | [zorba1029/wifi-api-server-unisem](https://github.com/zorba1029/wifi-api-server-unisem) |

Data flows through 1 → 2 → 3; 4 is a support server for sensor status reports and the mapping.

## Tech stack

Node.js, Express 4, kafka-node 2 (`HighLevelProducer`), http-proxy-middleware, winston, TOML configuration.

## Endpoints

| Path | Behavior |
|---|---|
| `POST /EventReceiver` | Reads `SSID`, `EVENTS`, `version` from the JSON body and produces one message to Kafka. Replies `{"status":"ok"}` immediately. |
| `POST /SensorDevicesReceiver` | Logs `id`, `pass`, `devices` and replies `ok`/`invalid`. Nothing is stored. |
| `/StatusReport`, `/StatusMessage`, `/StationLayoutInfo` | Proxied unchanged to the api-server. |

Request body for `/EventReceiver` (field names are upper case):

```json
{ "SSID": "2804", "EVENTS": [ { "MAC": "aa:bb:cc:dd:ee:ff", "RSSI": -59, "DSSTATUS": 1 } ], "version": "S200-S" }
```

Message produced to Kafka:

```json
{ "sensorID": "2804", "datetime": "1535974425000", "events": [ { "MAC": "aa:bb:cc:dd:ee:ff", "RSSI": -59, "DSSTATUS": 1 } ], "version": "S200-S" }
```

`datetime` is the server receive time (epoch ms) plus `timezone_delta` hours, not a time reported by the sensor. Every later stage treats it as local time.

## Configuration

Settings are read from `config/config.toml`, resolved against the current working directory, so the server must be started from the project root.

| Section | Key | Meaning |
|---|---|---|
| `http_options` | `http_port` | Listening port (8080 in the repository) |
| `http_options` | `http_proxy_host`, `http_proxy_port` | api-server address |
| `kafka_options` | `server_ip`, `server_port`, `topic` | Kafka broker and output topic |
| `server_options` | `timezone_delta` | Hours added to the server clock (3 on a UTC server, -6 on a KST development machine) |

`zookeeper_options`, `mysql_options` and `sensor_config` are loaded but not used by the active routes. `config-local.toml` and `config-remote.toml` are sample alternatives.

## Run

```bash
npm install
```

```bash
node wifi_receiver.js
```

Logs are written to `log/main-YYYY-MM-DD.log` (15 files kept) and `exceptions.log`.

### Starting the whole system

Start the parts in this order: Kafka A and B with their topics → Redis → MySQL/MariaDB with the pre-existing tables → api-server → collector-stations → analyzer → http-receiver. The reasons, the partition counts each topic needs and a test request are in [ARCHITECTURE.md](ARCHITECTURE.md), section 4.3. The order is derived from the code and has not been run.

## Known issues

- `npm start` fails: `package.json` points to `wifi_recevier.js` (typo). The actual file is `wifi_receiver.js`.
- There is no authentication or input validation. Malformed events are still produced to Kafka and dropped later by the collector.
- The HTTP reply does not wait for the Kafka acknowledgement; a failed send is only logged.
- `scripts/init-wifi-receiver.sh` still has `APP_NAME="cq-server.js"` from another project.
- Only the first ~280 lines of `controller/wifi.data.controller.js` belong to this system; the rest is unused code from another project.
- `config/*.toml` contains a database password in plain text.

## Further reading

[ARCHITECTURE.md](ARCHITECTURE.md) describes the whole system (sections 1–4) and this project in detail (section 5). A Korean version is in [ARCHITECTURE-ko.md](ARCHITECTURE-ko.md). Section 4.3 gives the start order of the whole system, section 5.7 the data formats.
