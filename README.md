# http-receiver

![Overall system architecture](docs/images/architecture.svg)

*Overall system architecture — this project is highlighted.*

HTTP entry point for the Istanbul Metrobus Wi-Fi passenger-flow system. It receives device-detection events from Wi-Fi sensors, stamps them with the server receive time, and produces them to Kafka. Sensor status requests are proxied to the api-server.

한국어: [README-ko.md](README-ko.md)

> **Project status.** This system was built as a PoC/trial and was never used commercially. The Wi-Fi sensors detected fewer than half of the smartphones actually present, so although the analysis algorithm was useful, the sensors could not collect enough valid data.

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

## Known issues

- `npm start` fails: `package.json` points to `wifi_recevier.js` (typo). The actual file is `wifi_receiver.js`.
- There is no authentication or input validation. Malformed events are still produced to Kafka and dropped later by the collector.
- The HTTP reply does not wait for the Kafka acknowledgement; a failed send is only logged.
- `scripts/init-wifi-receiver.sh` still has `APP_NAME="cq-server.js"` from another project.
- Only the first ~280 lines of `controller/wifi.data.controller.js` belong to this system; the rest is unused code from another project.
- `config/*.toml` contains a database password in plain text.

## Further reading

[ARCHITECTURE.md](ARCHITECTURE.md) describes the whole system (sections 1–4) and this project in detail (section 5). A Korean version is in [ARCHITECTURE-ko.md](ARCHITECTURE-ko.md).
