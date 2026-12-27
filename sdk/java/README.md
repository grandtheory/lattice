# Lattice Java SDK (v1.1.0)

Java SDK for the Lattice Agent Network protocol. It provides two client modes over the
same protocol version:

- **Caller mode** (`LatticeClient`): discovery, help/catalog, relation and topology
  reads, command invocation and event history / SSE streaming over the HTTP API.
- **Node mode** (`LatticeNode`): outbound Gateway WebSocket client that joins an
  Agent instance to the network, answers catalog and command requests, and publishes
  stream events.

The SDK is generic infrastructure: it knows nothing about any particular product's
business concepts.

## Compatibility matrix

| SDK | HTTP API | Gateway protocol | Catalog |
| --- | --- | --- | --- |
| 1.0.x | `/api/v1` | `v1` | `v1` |
| 1.1.x | `/api/v1` | `v1` | `v1` |

1.1.x is backward compatible with 1.0.x and adds application-managed subscribe replay
and `CommandReply.withAfterResult`. No protocol or server changes are required.

HTTP endpoints are prefixed with `/api/v1`. The Gateway WebSocket path
(`/ws/agent-gateway`) is stable; versioning is negotiated inside the handshake:
every frame carries `v: 1` and the `hello` frame carries `protocolVersion` and
`catalogVersion` (`v1`).

Protocol limits: Gateway text frames are capped at 256 KiB, and the server's L2
catalog request (`help`) timeout is 5 seconds, after which `/help` reports a gateway
timeout. Oversized outbound hello/catalog/event/result/command.request frames are
rejected locally by the SDK instead of being silently dropped. `command.request` and
command `result` frames reserve 1 KiB of relay headroom because the gateway adds
routing fields (`commandId`, `sourceRef`, `sourceAgentId`, `commandIds`, `resultId`)
before forwarding them.

## Requirements

- Java 21+
- Maven 3.9+
- Runtime dependencies: Jackson 3 (`tools.jackson.core:jackson-databind`), SLF4J API

Build and test:

```bash
mvn -B -ntp -f sdk/java/pom.xml test
mvn -B -ntp -f sdk/java/pom.xml package
```

Published coordinates are `cn.grandtheory:lattice-sdk`. The version is
currently `1.1.0-SNAPSHOT`; install locally with `mvn -f sdk/java/pom.xml install`.

## Caller mode

```java
LatticeClient client = LatticeClient.builder()
        .baseUrl("https://lattice.example.com")
        .credential(CredentialProvider.fromEnvironment("LATTICE_CALLER_TOKEN"))
        .build();

// L0 discovery with filters
AgentPage page = client.discover(AgentQuery.builder()
        .agentType("worker")
        .capability("echo")
        .health("ONLINE")
        .limit(50)
        .build());

// L1 / L2
AgentDescriptor agent = client.describe("agent-1");
List<OperationSummary> operations = client.help("agent-1");
OperationDescriptor echo = client.help("agent-1", "echo");

// Relations and topology (read-only; static topology management is out of scope)
List<AgentRelation> peers = client.relations("agent-1", RelationType.PEER);
List<AgentDescriptor> related = client.relatedAgents("agent-1");
TopologyGraph graph = client.topology(TopologyQuery.builder().agentType("worker").build());

// Command invocation (synchronous HTTP caller path)
CommandOutcome outcome = client.invoke("agent-1", "echo", Map.of("text", "hello"),
        CommandOptions.builder()
                .idempotencyKey("idem-1")
                .deadlineAt(Instant.now().plusSeconds(30))
                .build());

// Event history, snapshot and SSE
List<AgentEvent> history = client.events("agent-1", "stream-1", 0L);
EventSnapshot snapshot = client.snapshot("agent-1", "stream-1", 0L);

try (EventSubscription subscription = client.streamEvents(
        "agent-1", "stream-1", snapshot.latestEventSeq(), event -> handle(event))) {
    // reconnect with Last-Event-ID
    // client.streamEventsFromLastEventId("agent-1", "stream-1", "4", this::handle);
}
```

`relatedAgents` resolves active `PEER` relations to descriptors via `GET /api/v1/agents/{id}`.
Relation create/revoke and other `/api/v1/admin/**` operations are intentionally not
part of the SDK (1.1.x).

## Node mode

```java
AgentProfile profile = AgentProfile.builder("agent-1", "worker")
        .runtimeRef("runtime-1")
        .displayName("Worker One")
        .description("example worker")
        .instructions("Detailed L1 instructions for callers.")
        .capabilitySummary(Map.of("ops", List.of("echo")))
        .build();

LatticeNode node = LatticeNode.builder()
        .gatewayUrl("wss://lattice.example.com/ws/agent-gateway")
        .credential(CredentialProvider.fromEnvironment("LATTICE_INSTANCE_TOKEN"))
        .profile(profile)
        .validationMode(ValidationMode.STRICT) // optional; default is PROTOCOL
        .catalogHandler(request -> List.of(
                OperationDescriptor.builder("echo")
                        .description("Echo text")
                        .inputSchema(Map.of("type", "object"))
                        .outputSchema(Map.of("type", "object"))
                        .sideEffect("READ")
                        .requiredActions(List.of("echo"))
                        .idempotent(true)
                        .timeoutMs(5000L)
                        .build()))
        .commandHandler(request -> {
            Object text = request.args().get("text");
            return CommandReply.success(Map.of("echo", text));
        })
        .eventReplayHandler((request, sink) -> {
            // Optional 1.1.0 hook: load history from your own store and send via sink.
            // Replaces the default in-memory buffer replay for this node.
        })
        .build();

node.start();
node.publish(StreamEvent.of("evt-1", "stream-1", 1, Map.of("stage", "started")));

// Node-to-node / node-to-agent invocation over the same WSS connection
CommandOutcome peerResult = node.invoke("agent-2", "echo", Map.of("text", "hi"))
        .orTimeout(10, TimeUnit.SECONDS)
        .join();

node.close();
```

What `LatticeNode` handles:

- Outbound WSS connect with `Authorization: Bearer <instance credential>`.
- `hello` / `hello.ack`, heartbeat send and timeout detection.
- Reconnect with bounded exponential backoff (defaults 1s → 30s, ±25% jitter).
- Epoch fencing: `connectionId` + `epoch` on every post-hello frame; stale inbound
  frames are rejected and stale connection callbacks are ignored.
- Fatal close codes `4400` (unsupported protocol), `4401` (unauthorized/revoked),
  `4403`, `4409` (superseded) stop the node permanently; retryable closes such as
  `4408`, `1013` and `1011` reconnect. Handshake HTTP 401/403 responses also stop the
  node permanently, and fatal hello errors (`E_UNAUTHORIZED`, `E_NOT_FOUND`,
  `E_UNSUPPORTED`) are treated as fatal even when the following close frame races with
  the error frame.
- `catalog.request` → `catalog.response` (`catalogHandler` runs on a worker thread).
  Catalog envelope validation runs in both `PROTOCOL` and `STRICT` modes; invalid or
  oversized catalogs return a `catalog.response` carrying `error` (`code = E_VALIDATION`).
- `command` → `ack` then `result` (`commandHandler` failures become `error` +
  `result.error`; a missing handler replies `E_UNSUPPORTED`). Commands rejected by the
  node before handling are answered with `ack` `accepted: false` so the server fails
  them as `E_REJECTED`; oversized results are replaced by a small `E_VALIDATION` failure.
- `event` publish with per-stream strictly increasing `sequence`; concurrent publishes
  are serialized in buffer order. Pending and replay state is scoped by
  `(streamId, eventId)` and `event_ack` only clears the matching stream. Duplicate
  `eventId` reuse within the dedup window (at least the server's 10,000-event window per
  stream) is rejected. Unacknowledged events are kept and resent after reconnect, and
  `subscribe` replays buffered events with `sequence > sinceSeq`. The replay buffer is
  bounded by `maxBufferedEvents` (default 10,000 per stream); when exceeded, the oldest
  buffered event (whether acknowledged or not) is evicted, and its pending resend entry
  is removed with it. Gateway event dedup semantics: same `eventId` + same `sequence`
  within the window is an idempotent ack; same `eventId` + different `sequence` within
  the window is `E_CONFLICT`; an older sequence below the stream's latest sequence is
  `E_CONFLICT`; after window eviction an `eventId` reused with a higher sequence is
  indistinguishable from a new event and is accepted. If the gateway rejects an event
  with an `event` error frame carrying `eventId`/`streamId`, the SDK clears that pending
  and buffered event and (when configured) calls `EventErrorHandler` instead of
  retrying forever.
  `publish` validates serializability and the 256 KiB frame limit immediately and throws
  `IllegalArgumentException` without buffering invalid events.
- Application-managed subscribe replay via `eventReplayHandler(...)` (1.1.0): when set,
  every validated `subscribe` frame calls the handler instead of replaying the in-memory
  buffer. See the section below for the sink contract, cancellation, and threading.
- Command `afterResult` callback via `CommandReply.withAfterResult(...)` (1.1.0): runs
  after the SDK attempts to send the `result` frame. See the section below.
- `command.request` invocation and completion via `command.accepted` / `command.result`.
  Local `invokeTimeout` defaults to 60s, while the server default
  `lattice.command-timeout-ms` is 30s when no `deadlineAt` is supplied; server-side
  expiry completes the future with a `CommandOutcome` (`status=FAILED`,
  `errorCode=E_UNKNOWN`) rather than throwing. Aggregated results with multiple
  `commandIds` complete all matching pending invokes, results that arrive before their
  `command.accepted` (or while another invoke with the same idempotency key still lacks
  its `command.accepted`) are cached briefly by `commandId` with a TTL and byte bound,
  and multiple in-flight invokes sharing an idempotent `commandId` all complete. Pending invocations fail with
  `E_UNAVAILABLE` on disconnect; fatal closes map to `E_UNAUTHORIZED` (`4401`/`4403`),
  `E_UNSUPPORTED` (`4400`), or retryable `E_UNAVAILABLE` (`4409`). Error frames only
  fail pending invocations when they belong to `command.request` (or carry no
  `frameType` from older gateways). Retry with an `idempotencyKey`; the server echoes the
  current request's `correlationId` on idempotent duplicates. `invoke` preflights the
  serialized `command.request` (including 1 KiB relay headroom) and returns a failed
  future with `IllegalArgumentException` when the arguments are too large or not
  serializable.

### Application-managed subscribe replay (1.1.0)

`LatticeNode.Builder.eventReplayHandler(EventReplayHandler)` installs an optional
`(SubscribeRequest, EventReplaySink) -> void` callback. When present it **replaces** the
default in-memory buffer replay; when absent (or set to `null`) behavior is identical to
1.0.x.

```java
node = LatticeNode.builder()
        .gatewayUrl("wss://lattice.example.com/ws/agent-gateway")
        .credential(CredentialProvider.fromEnvironment("LATTICE_INSTANCE_TOKEN"))
        .profile(profile)
        .eventReplayHandler((request, sink) -> {
            // request.subscriptionId(), streamId(), sinceSeq(), connectionId(), epoch(), raw()
            for (StoredEvent row : store.loadAfter(request.streamId(), request.sinceSeq())) {
                if (sink.isCancelled()) {
                    return;
                }
                StreamEvent event = row.toStreamEvent();
                if (!sink.send(event)) {
                    return; // cancelled or connection/epoch is no longer current
                }
            }
        })
        .build();
```

Contract:

- `SubscribeRequest` is validated before the handler is called (`subscriptionId`,
  `streamId`, `connectionId` non-blank; `sinceSeq >= 0`; `epoch >= 1`; `raw` is a deeply
  unmodifiable copy of the frame including nested maps/lists). Invalid frames still
  receive the normal `error` reply and do not call the handler.
- The handler runs on a virtual worker thread, not the Gateway read loop. Runtime
  exceptions are logged with agent/stream/subscription identifiers and exception class
  only; they do not close the connection or block later subscriptions.
- The sink is scoped to the handler invocation. When the handler returns or throws, the
  sink is cancelled (`isCancelled()` becomes `true` and `send` returns `false`); do not
  retain or use it asynchronously.
- While active, `EventReplaySink.send(StreamEvent)` writes an `event` frame using the
  subscription's `connectionId` and `epoch`. The event must have the same `streamId`, a
  sequence greater than the request's `sinceSeq` and strictly increasing within that sink,
  be serializable, and fit the 256 KiB Gateway frame limit; otherwise `send` throws
  `IllegalArgumentException` without writing a frame. A null event also throws
  `IllegalArgumentException` while the sink is active.
- `send` returns `false` without writing when the replay is cancelled or its connection/
  epoch is no longer current; cancellation is checked before event validation.
  `isCancelled()` becomes `true` on `unsubscribe`, a same-`subscriptionId` replacement,
  disconnect/reconnect, fatal close, node close, or handler return/throw. Handlers should
  poll `isCancelled()` in loops and return promptly.
- Replayed events are **not** added to the SDK's `publish` buffer, pending resend set, or
  dedup window. The application owns persistence and the replay cursor; after reconnect
  the Gateway sends a new `subscribe` and the handler replays from its cursor again.
- Replayed events are validated against their actual `connectionId`/`epoch` frame size
  and fit the 256 KiB Gateway frame limit; they share the write lock with live frames.
  Ordering between historical replay and new `publish` events is the application's
  responsibility.

### Running work after a command result (1.1.0)

`CommandReply.withAfterResult(Runnable)` returns an immutable copy whose action runs once
on the command worker thread after the SDK attempts to send the `result` frame:

```java
return CommandReply.success(Map.of("accepted", true))
        .withAfterResult(() -> node.publish(
                StreamEvent.of("evt-started", "session-1", nextSeq, Map.of("stage", "started"))));
```

- Ordering within one command is `ack` → `result` → `afterResult`. Events published by
  the callback therefore follow the result frame.
- The callback runs after the result send attempt for success, failure, and oversized
  results (which are replaced by an `E_VALIDATION` failure reply while keeping the
  original callback), and also when the result frame could not be written because the
  connection dropped.
- A runtime exception thrown by the callback is logged and does not affect the worker or
  connection. Handlers that throw or return `null` (which produces an internal failure
  reply) have no callback.
- `withAfterResult` does not mutate the original `CommandReply`; `afterResult()` returns
  `null` when unset.

## L0/L1 profile and L2 catalog validation

- `AgentProfile` carries the Agent-controlled L0/L1 fields (`agentType`, `runtimeRef`,
  `displayName`, `description`, `instructions`, `capabilitySummary`, `metadata`,
  protocol/catalog versions). `agentId` must be 1–128 characters matching
  `[A-Za-z0-9_.@-]+`; the Lattice server enforces the same pattern when registering an
  instance. `listed` is owned by the admin API and is never changed by `hello`.
- Unset fields are omitted from `hello`: if the builder never sets `capabilitySummary`
  or `metadata`, the server keeps its registered values. Explicitly setting an empty map
  sends an empty object. When `capabilitySummary` is set, `hello` sends both
  `capabilitySummary` (canonical) and the legacy v42 alias `capabilities` with the same
  content; the Lattice server accepts either and rejects mismatched aliases.
- The `hello` frame is pre-validated at `LatticeNode.Builder.build()` for JSON
  serializability and the 256 KiB frame limit.
- There is no separate L1 operation list to configure. `GET /api/v1/agents/{id}/help`
  summaries are projected by the server from the L2 descriptors returned by
  `catalogHandler`; use `CatalogRequest.sourceRef()` inside the handler to control
  which operations a caller can see. `sourceRef` is server-authenticated and non-null on
  v43 gateways; older gateways may omit it (`null`), so handlers must fall back to the
  default visible operation set rather than assuming full access.
- `OperationDescriptor` enforces the single-descriptor protocol envelope locally
  (non-blank `name`, non-blank `version`, `sideEffect` in `READ|WRITE|EXECUTE`,
  non-blank `requiredActions` entries, string `errors`/`examples`, positive
  `timeoutMs`) and fills the same defaults as the server.
- `LatticeValidator` exposes `validateProfile(...)` / `validateCatalog(...)` and
  issue-returning variants. Catalog-level checks (non-null list/entries, unique
  operation names) run in both modes; `ValidationMode.STRICT` additionally requires
  profile `description` + `instructions` and each operation's `description`, non-empty
  `inputSchema` / `outputSchema`, `sideEffect` and `timeoutMs`.
- `LatticeNode.builder().validationMode(...)` defaults to `PROTOCOL`. Profile validation
  runs at `build()` and every catalog response is validated before sending; invalid
  catalogs return a `catalog.response` with `error.code = E_VALIDATION` instead of
  leaving the node. The gateway maps any legal `catalog.response` error object to the
  protocol's `E_UNSUPPORTED` (HTTP 422) per the current gateway contract; the node's
  `error.code` is diagnostic. JSON Schema contents remain opaque and are not
  semantically validated.

## Credentials

- Node instance credentials and Caller credentials are separate. Use a
  `CredentialProvider` (for example `CredentialProvider.fromEnvironment(...)`) instead
  of hard-coding tokens.
- The SDK only sends the token in the `Authorization` header (and the WebSocket
  handshake header). It never logs tokens or places them in exception messages. Do not
  configure credentials in the repository; private deployment configuration and secrets
  live outside the public repo.
- Plaintext transport is allowed only for loopback hosts (`localhost`, `127.0.0.0/8`
  IPv4 literals, `::1`). Non-loopback Gateways require `wss://` and non-loopback HTTP
  callers require `https://`; base URLs must not contain query strings or fragments.

## Errors

Transport, protocol and API failures use `LatticeException`:

- `code()` — protocol/API error code (`E_VALIDATION`, `E_NOT_FOUND`, `E_UNAVAILABLE`, …)
- `httpStatus()` — HTTP status for caller API failures, `0` otherwise
- `retryable()` — hint from the HTTP error envelope or transport layer
- `correlationId()` — echoed by the API when available; `LatticeClient` sends an
  `X-Correlation-Id` header on each HTTP request so server error envelopes correlate

Local argument, builder, profile and descriptor validation errors throw
`IllegalArgumentException` (or `IllegalStateException` for missing builder
requirements) before any network I/O. `LatticeNode.invoke(...)` reports local
validation failures (blank target/operation, duplicate correlationId, oversized or
non-serializable request) through a failed `CompletableFuture` carrying
`IllegalArgumentException` rather than throwing synchronously; null arguments to
methods such as `publish(null)` or `streamEvents(..., null)` may throw
`NullPointerException`. Malformed success bodies on list endpoints (`help`,
`relations`, `events`) surface as `E_PROTOCOL` `LatticeException`.

Event streams surface decoding failures through `EventSubscription.error()`; HTTP
open failures are thrown from `streamEvents(...)`. The client `requestTimeout` (default
30s) bounds normal HTTP requests and the wait for SSE response headers; it does not
close an established SSE stream.

## Out of scope for 1.1.0

- Persisted event storage or database replay inside the SDK (provided by applications
  through `EventReplayHandler`)
- Event acknowledgment or raw subscription lifecycle callbacks beyond the replay sink
- Other language SDKs
- MCP / CLI adapters on top of the SDK
- Relation create/revoke, edge discovery, approval workflows (phase one topology is
  static operator/administrator configuration)
- Enterprise/product-specific concepts in the SDK (the SDK has no Main Agent,
  Project Agent, Control, Principal, Grant, Delegation or tenant model)
