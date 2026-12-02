# Room traffic uses hand-written WebSockets and Redis, not Reverb

Laravel for Rust comes with Reverb and broadcasting, which already provide fan-out, presence channels and reconnection over the Pusher protocol. We deliberately don't use them for Room traffic. Instead, Rooms use plain axum `WebSocketUpgrade` handlers inside the Laravel app, with Redis (Pub/Sub, then Streams, then Lua) carrying state between nodes. Fan-out, presence, Reconnect, Capacity and Join placement across nodes are the things this project exists to build. Reverb would hide all of them, and the framework's local Reverb server is meant for development only.

## Considered Options

- **Reverb with Echo:** the least code to write, and it already has presence channels. Rejected because it skips every milestone.
- **A separate WebSocket service outside Laravel:** gives full control. Rejected because one Laravel app keeps the framework's config, tracing, Redis and middleware in one place.
