# TODO

Milestones, in order of increasing difficulty. Everything is built inside the Laravel for Rust app, using `laravel::redis` for Redis work and plain axum WebSocket handlers for sockets (not Reverb).

- [ ] **Single-node chat.** An axum `WebSocketUpgrade` handler routed through Laravel, and a `HashMap<RoomId, broadcast::Sender>`. Split each socket into read and write halves, use `tokio::select!`, and handle disconnects cleanly.
- [ ] **Multi-node with Redis Pub/Sub.** Each instance subscribes to the channels for its active rooms and forwards messages to its local sockets, so a user on node A can talk to a user on node B.
- [ ] **Presence.** Track who's online across nodes with Redis keys that have TTLs, refreshed by heartbeats. When a node crashes, its users must disappear without ever sending a "disconnect" message.
- [ ] **Reliable delivery and reconnection.** Swap Pub/Sub for Redis Streams (`XADD`/`XREAD` through `laravel::redis`). A client that reconnects sends its last-seen message ID and gets everything it missed.
- [ ] **Backpressure.** A slow client mustn't eat memory or stall everyone else. Use a bounded channel per connection and pick a policy: drop messages, disconnect the client, or merge updates.
- [ ] **Rate limiting.** A token-bucket or sliding-window limiter as a Redis Lua script (through `laravel::redis`), so the check-and-decrement is atomic across nodes. Wrap it as a tower layer and register it as Laravel middleware.
- [ ] **Graceful shutdown.** On SIGTERM, stop accepting connections, tell clients to reconnect elsewhere, drain, then exit, hooking into the Laravel app's shutdown. Deploys mustn't drop messages.
- [ ] **Prove it works.** A Rust load-test client that opens 10k+ connections. Use the framework's tracing with OpenTelemetry export for metrics: connections per node, p99 message latency and Redis round-trips. Kill nodes mid-test and watch recovery.
