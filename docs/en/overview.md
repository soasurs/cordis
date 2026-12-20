# System Overview

Cordis is a realtime communication backend centered on guilds, channels, and
messages. It uses Go 1.26, gRPC for internal calls, Connect-RPC for the public
HTTP API, and WebSocket for realtime clients.

```mermaid
flowchart LR
    Client -->|Connect-RPC| API
    Client -->|WebSocket| Gateway
    API --> Authenticator
    API --> User
    API --> Guild
    API --> Message
    Authenticator --> User
    Message --> Guild
    Gateway -->|SessionService.Connect| Session
    Session --> Authenticator
    Session --> Guild
    Session --> Presence
    User -->|Outbox + Relay| Kafka
    Guild -->|Outbox + Relay| Kafka
    Message -->|Outbox + Relay| Kafka
    Presence -->|best-effort after persist| Kafka
    Kafka --> Dispatcher
    Dispatcher -->|Dispatch*Event| Session
    Gateway --> etcd
    Session --> etcd
    Dispatcher --> etcd
    Gateway --> Redis
    Session --> Redis
    Dispatcher --> Redis
    Presence --> Redis
    User --> PostgreSQL
    Authenticator --> PostgreSQL
    Guild --> PostgreSQL
    Message --> PostgreSQL
```

The API is an edge adapter and owns no domain data. User, Authenticator, Guild,
and Message own their PostgreSQL data. Gateway is a transport proxy. Session is
stateful and owns logical realtime sessions, visibility snapshots, and replay buffers.
Dispatcher converts Kafka domain events into calls to the relevant Session
nodes. etcd stores the leased Session-node directory. Redis stores resume
ownership, aggregate realtime routes, and Presence state.

Database transactions are the business consistency boundary. User, Guild, and
Message commit outbox rows atomically with business changes and deliver them to
Kafka through separate relay processes. Presence is the only domain service
that still publishes to Kafka best-effort after persisting state. Realtime
delivery is not required for a successful business RPC.

Repository layout:

- `proto/api`: public edition 2023 opaque Go API and Connect-Go generation;
- `proto/<service>`: internal edition 2023 opaque Go API generation;
- `services/<service>/v1`: service entrypoints and implementation;
- `pkg`: shared infrastructure and stable event/error definitions;
- `gen`: generated code, never edited manually.
