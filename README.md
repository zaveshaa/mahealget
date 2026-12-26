# mahealget

Server telemetry collection and monitoring.

## Console mode

Single binary, no Docker or local infrastructure. Both machines need outbound WSS to `broker.emqx.io:8084` (override with `--broker`). Payloads are encrypted end-to-end with AES-256-GCM using the pairing key.

On the machine to monitor (macOS Intel):

```sh
./mahealget host
```

Output:

```text
device id:  d1cde56a1164
pairing key: 348497dca01b783c24048cc431038359
broker:     wss://broker.emqx.io:8084/mqtt
```

On the controlling machine (Windows PowerShell):

```powershell
.\mahealget.exe watch d1cde56a1164 --key 348497dca01b783c24048cc431038359
```

For a single snapshot: `.\mahealget.exe watch <device-id> --key <pairing-key> --once`.
Add `--json` for full JSON snapshots.

Interactive commands: `get`, `ping`, `interval <duration>`, `quit`.

Host options: `--id`, `--key`, `--broker`, `--interval` (default `5s`), `--json`.
Identity is stored in `~/.mahealget/identity.json`.

## Pipeline mode (PostgreSQL + Redis + Kafka)

Requirements: Go 1.23+, Docker with Compose.

```sh
make up
make run-server
make run-agent
```

Build Linux binaries: `make build-linux`.
Build console binaries for macOS/Windows: `make build-cli`.

### Configuration

| Variable | Default | Description |
| --- | --- | --- |
| `MAHEALGET_HOST` | hostname | Node name reported by the agent |
| `MAHEALGET_INTERVAL` | `10s` | Collection interval |
| `MAHEALGET_AGENT_ADDR` | `:9100` | Agent local `/health` address |
| `MAHEALGET_SERVER_ADDR` | `:8080` | Server API address |
| `MAHEALGET_API_KEY` | `mahealget` | `X-API-Key` header value |
| `MAHEALGET_CACHE_TTL` | `5m` | Redis entry TTL |
| `KAFKA_BROKERS` | `localhost:9092` | Comma-separated brokers |
| `KAFKA_TOPIC` | `telemetry.snapshots` | Kafka topic |
| `KAFKA_WORKERS` | `4` | Consumer workers |
| `POSTGRES_URL` | `postgres://mahealget:mahealget@localhost:5432/mahealget?sslmode=disable` | PostgreSQL DSN |
| `REDIS_URL` | `redis://localhost:6379` | Redis URL |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |
| `CPU_WARNING` / `CPU_CRITICAL` | `70` / `90` | CPU thresholds (%) |
| `MEMORY_WARNING` / `MEMORY_CRITICAL` | `75` / `90` | Memory thresholds (%) |
| `TEMP_WARNING` / `TEMP_CRITICAL` | `75` / `90` | Temperature thresholds (°C) |

### REST API

```sh
curl http://localhost:8080/health
curl -H 'X-API-Key: mahealget' http://localhost:8080/nodes
curl -H 'X-API-Key: mahealget' http://localhost:8080/nodes/HOST/metrics
curl -H 'X-API-Key: mahealget' 'http://localhost:8080/nodes/HOST/history?limit=100'
```
