# Known bugs

- `metrics_history` schema (`migrations/001_init.sql`) has no `cpu_count` column, but `internal/server/storage.go` inserts/selects `cpu_count`. Pipeline mode will fail to write/read snapshots until the migration is aligned.
- `internal/transport/mqtt.go` `publishRaw`/`Subscribe` wait for broker ACK; on reconnect the 5s wait x 20 retries can block snapshot collection and delay shutdown (`publish snapshot: context canceled` may appear on forced exit).
- macOS SMC can report sentinel values (e.g. `129.0`, `0.0`) for absent sensors; values `<=0` or `>=125` are ignored (`internal/agent/collector.go`), which also hides legitimate readings above 125°C.
- Console mode uses a public MQTT broker (`broker.emqx.io`, WSS). Broker-side disconnects are auto-reconnected, but availability, rate limits, and topic visibility depend on the broker.
- Pairing key is printed to stdout and stored unencrypted in `~/.mahealget/identity.json` (mode 0600). Anyone with the ID and key can subscribe to the device topic.
- Agent publishes snapshots even when `KAFKA_BROKERS` is unreachable; messages are not buffered across process restart (fire-and-log behavior).
- `internal/server/consumer.go` does not commit on handler errors and retries the same message after Kafka redelivery; a permanently invalid-but-decodable snapshot can block partition progress.
- No authentication/rate limiting on the agent local `/health` endpoint (binds to `:9100` by default).
- `go.mod` is pinned to dependency versions compatible with Go 1.23; newer upstream releases are not used.
