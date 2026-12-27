# TODO

- [ ] Fix `metrics_history` schema / storage mismatch for `cpu_count`.
- [ ] Add migration versioning for schema changes.
- [ ] Add tests for collector threshold evaluation and transport packet encrypt/decrypt.
- [ ] Add integration test for Kafka -> storage -> HTTP API path.
- [ ] Make MQTT publish non-blocking on reconnect (queue with bounded size / drop-oldest policy).
- [ ] Add `--broker`/identity validation and clearer error messages.
- [ ] Support self-hosted MQTT broker configuration example.
- [ ] Add optional mTLS/token auth for console transport instead of shared key only.
- [ ] Add Windows service / launchd install instructions.
- [ ] Add API pagination and node status filters.
- [ ] Add metrics export (Prometheus) endpoint.
- [ ] Add CI (go test, go vet, build matrix).
