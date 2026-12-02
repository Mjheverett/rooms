@AGENTS.md

## Project

Rooms: live multiplayer rooms over WebSockets. Users join a room, see who's present, and exchange messages or game actions in real time. The feature stays simple on purpose. The real goal is horizontal scale: 3+ instances behind a load balancer that share state through Redis. No instance may assume it holds every connection for a room.

Work through the milestones in `TODO.md` in order, and tick each one off when it's done. In order, they cover: single-node chat, Redis Pub/Sub across nodes, presence through TTL keys, Redis Streams for replay on reconnect, backpressure, a Redis Lua rate limiter as a tower layer, graceful shutdown, and a 10k-connection load test with metrics.

### Built with Laravel for Rust

The whole app is a Laravel for Rust app. Use the framework's own APIs wherever they cover what a milestone needs, and check its docs first (see `AGENTS.md`).

- **Redis:** use `laravel::redis` for commands, Pub/Sub, Lua scripts and pipelines; see the framework's `redis.md`. Don't add fred or redis-rs.
- **WebSockets:** write the room socket as a plain axum `WebSocketUpgrade` handler. Laravel handlers accept any axum extractor, and the framework re-exports `axum`. That needs axum's `ws` feature, added in `Cargo.toml`.
- **Reverb and broadcasting:** don't use these for room traffic. Reverb is a dev-only Pusher server that already handles fan-out, presence and reconnection, which are the things these milestones are meant to build by hand.
- **Test databases:** tests must not create copies of databases, so `src/testing.rs` deliberately leaves out `refresh_database()`. This overrides the testing skill's advice to keep it. Rooms persists nothing to Postgres (ADR 0001), so tests don't need a database.
- **Middleware, tracing, persistence:** tower layers work as Laravel middleware. Use the framework's tracing (OpenTelemetry export) and its Postgres models for anything persisted.

## Plan Mode

- Make the plan extremely concise. Sacrifice grammar for the sake of concision.
- At the end of each plan, give me a list of unresolved questions to answer, if any.

## Agent skills

### Issue tracker

Issues are tracked in this repo's GitHub Issues via the `gh` CLI. See `docs/agents/issue-tracker.md`.

### Triage labels

Default five-role vocabulary (`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`). See `docs/agents/triage-labels.md`.

### Domain docs

Single-context: one root `GLOSSARY.md` plus `docs/adr/`. See `docs/agents/domain.md`.
