# Rooms

Live multiplayer rooms over WebSockets. Users join a room, see who else is there, and exchange messages or game actions in real time.

The room feature is deliberately simple. The point is to run three or more server instances behind a load balancer and have them share state through Redis, instead of one process holding every connection in memory.

## What it covers

- Cross-node messaging with Redis Pub/Sub, then Redis Streams for replay on reconnect
- Presence across nodes using TTL keys and heartbeats, including when a node crashes
- Backpressure for slow clients, using bounded per-connection channels
- Rate limiting that holds across nodes, using a Redis Lua script wrapped as a tower layer
- Graceful shutdown that drains connections without dropping messages
- A Rust load-test client (10k+ connections) and metrics, with nodes killed mid-test

See [TODO.md](TODO.md) for the milestones.

## Stack

A [Laravel for Rust](https://laravel.com/rust/docs) app, which is built on tokio and axum, with an Inertia + React frontend. It uses the framework's own tools: Redis (Pub/Sub, Streams, Lua), tower-compatible middleware, tracing with OpenTelemetry export, and Postgres models for persistence.

Room sockets are hand-written axum WebSocket handlers inside the Laravel app. They don't use the framework's Reverb or broadcasting, because building fan-out, presence and reconnection across nodes is the point of the project.

## Development

Needs Redis on `127.0.0.1:6379` (for example `brew install redis && brew services start redis`). Tests use Redis database 15.

- Tests: `cargo test`
- Lint: `cargo clippy --all-targets`
- Frontend typecheck: `npm run types:check`
- Frontend build: `npm run build`

## License

MIT. See [LICENSE.md](LICENSE.md).
