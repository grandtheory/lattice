package cn.grandtheory.lattice.sdk.node;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import cn.grandtheory.lattice.sdk.LatticeException;
import cn.grandtheory.lattice.sdk.LatticeProtocol;
import cn.grandtheory.lattice.sdk.auth.CredentialProvider;
import cn.grandtheory.lattice.sdk.internal.JsonSupport;
import cn.grandtheory.lattice.sdk.model.AgentProfile;
import cn.grandtheory.lattice.sdk.model.CommandOptions;
import cn.grandtheory.lattice.sdk.model.CommandOutcome;
import cn.grandtheory.lattice.sdk.model.OperationDescriptor;
import cn.grandtheory.lattice.sdk.validation.LatticeValidator;
import cn.grandtheory.lattice.sdk.validation.ValidationMode;

@Timeout(10)
class LatticeNodeTest {

    private LatticeNode node;

    @AfterEach
    void tearDown() {
        if (node != null) {
            node.close();
        }
    }

    @Test
    void connectsSendsHelloAndHandlesHeartbeat() {
        FakeTransport transport = new FakeTransport();
        AtomicInteger heartbeats = new AtomicInteger();
        transport.onSend = sent -> {
            switch (sent.type()) {
                case "hello" -> replyHelloAck(transport, sent, 15, 60);
                case "heartbeat" -> {
                    heartbeats.incrementAndGet();
                    Map<String, Object> request = sent.frame();
                    transport.push(transport.connections.get(sent.connectionIndex()),
                            JsonSupport.write(mapOf(
                                    "v", 1,
                                    "type", "heartbeat.ack",
                                    "connectionId", request.get("connectionId"),
                                    "epoch", request.get("epoch"),
                                    "serverTime", "2026-01-01T00:00:15Z")));
                }
                default -> {
                }
            }
        };
        node = baseBuilder(transport)
                .profile(AgentProfile.builder("agent-1", "worker")
                        .runtimeRef("runtime-1")
                        .displayName("Agent One")
                        .description("test worker")
                        .instructions("do work")
                        .capabilitySummary(Map.of("ops", List.of("echo")))
                        .metadata(Map.of("region", "local"))
                        .build())
                .build();
        node.start();

        awaitUntil("node established", node::isEstablished);
        assertThat(node.state()).isEqualTo(NodeState.ESTABLISHED);
        assertThat(node.connectionId()).isEqualTo("conn-1");
        assertThat(node.epoch()).isEqualTo(1L);
        assertThat(transport.connections).hasSize(1);
        assertThat(transport.connections.get(0).uri)
                .isEqualTo(URI.create("ws://127.0.0.1:8080/ws/agent-gateway"));
        assertThat(transport.connections.get(0).bearerToken).isEqualTo("node-secret-token");

        Map<String, Object> hello = transport.sentOfType("hello").get(0).frame();
        assertThat(hello)
                .containsEntry("v", 1)
                .containsEntry("type", "hello")
                .containsEntry("agentId", "agent-1")
                .containsEntry("agentType", "worker")
                .containsEntry("runtimeRef", "runtime-1")
                .containsEntry("displayName", "Agent One")
                .containsEntry("description", "test worker")
                .containsEntry("instructions", "do work")
                .containsEntry("protocolVersion", "v1")
                .containsEntry("catalogVersion", "v1")
                .containsEntry("capabilitySummary", Map.of("ops", List.of("echo")))
                .containsEntry("capabilities", Map.of("ops", List.of("echo")))
                .containsEntry("metadata", Map.of("region", "local"));
        assertThat(JsonSupport.write(hello)).doesNotContain("node-secret-token");

        awaitUntil("heartbeat sent", () -> heartbeats.get() >= 1);
        Map<String, Object> heartbeat = transport.sentOfType("heartbeat").get(0).frame();
        assertThat(heartbeat)
                .containsEntry("v", 1)
                .containsEntry("connectionId", "conn-1")
                .containsEntry("epoch", 1);
        assertThat(node.isEstablished()).isTrue();
    }

    @Test
    void answersCatalogRequestWithOperations() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        AtomicReference<CatalogRequest> captured = new AtomicReference<>();
        node = baseBuilder(transport)
                .catalogHandler(request -> {
                    captured.set(request);
                    return List.of(OperationDescriptor.builder("echo")
                            .description("Echo text")
                            .inputSchema(Map.of("type", "object"))
                            .outputSchema(Map.of("type", "object"))
                            .sideEffect("READ")
                            .requiredActions(List.of("echo"))
                            .idempotent(true)
                            .timeoutMs(1000L)
                            .errors(List.of("E_VALIDATION"))
                            .build());
                })
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "catalog.request",
                "requestId", "req-1",
                "sourceRef", "caller-api",
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitUntil("catalog response", () -> transport.countOfType("catalog.response") == 1);

        assertThat(captured.get()).isNotNull();
        assertThat(captured.get().requestId()).isEqualTo("req-1");
        assertThat(captured.get().sourceRef()).isEqualTo("caller-api");

        Map<String, Object> response = transport.sentOfType("catalog.response").get(0).frame();
        assertThat(response)
                .containsEntry("v", 1)
                .containsEntry("requestId", "req-1")
                .containsEntry("connectionId", "conn-1")
                .containsEntry("epoch", 1);
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> operations = (List<Map<String, Object>>) response.get("operations");
        assertThat(operations).hasSize(1);
        assertThat(operations.get(0))
                .containsEntry("name", "echo")
                .containsEntry("description", "Echo text")
                .containsEntry("sideEffect", "READ")
                .containsEntry("idempotent", true)
                .containsEntry("timeoutMs", 1000)
                .containsEntry("requiredActions", List.of("echo"))
                .containsEntry("inputSchema", Map.of("type", "object"));
    }

    @Test
    void acknowledgesCommandThenSendsResult() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        List<NodeCommandRequest> handled = new ArrayList<>();
        node = baseBuilder(transport)
                .commandHandler(request -> {
                    handled.add(request);
                    if ("fail".equals(request.operation())) {
                        return CommandReply.failure("E_DENIED", "not allowed", false);
                    }
                    return CommandReply.success(Map.of("echo", request.args().get("text")));
                })
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        String deadline = Instant.parse("2026-01-01T00:05:00Z").toString();
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "command",
                "commandId", "cmd-1",
                "correlationId", "corr-1",
                "idempotencyKey", "idem-1",
                "sourceRef", "caller-api",
                "sourceAgentId", "agent-src",
                "targetAgentId", "agent-1",
                "operation", "echo",
                "args", Map.of("text", "hello"),
                "headers", Map.of("trace", "t-1"),
                "deadlineAt", deadline,
                "connectionId", "conn-1",
                "epoch", 1)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "command",
                "commandId", "cmd-2",
                "correlationId", "corr-2",
                "targetAgentId", "agent-1",
                "operation", "fail",
                "args", Map.of(),
                "headers", Map.of(),
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitUntil("two results", () -> transport.countOfType("result") == 2);

        assertThat(handled).hasSize(2);
        NodeCommandRequest first = handled.get(0);
        assertThat(first.commandId()).isEqualTo("cmd-1");
        assertThat(first.correlationId()).isEqualTo("corr-1");
        assertThat(first.idempotencyKey()).isEqualTo("idem-1");
        assertThat(first.sourceRef()).isEqualTo("caller-api");
        assertThat(first.sourceAgentId()).isEqualTo("agent-src");
        assertThat(first.targetAgentId()).isEqualTo("agent-1");
        assertThat(first.operation()).isEqualTo("echo");
        assertThat(first.args()).containsEntry("text", "hello");
        assertThat(first.headers()).containsEntry("trace", "t-1");
        assertThat(first.deadlineAt()).isEqualTo(Instant.parse(deadline));

        List<FakeTransport.Sent> all = transport.sent;
        int ackIndex = indexOfType(all, "ack", "cmd-1");
        int resultIndex = indexOfType(all, "result", "cmd-1");
        assertThat(ackIndex).isGreaterThanOrEqualTo(0);
        assertThat(resultIndex).isGreaterThan(ackIndex);

        Map<String, Object> ack = all.get(ackIndex).frame();
        assertThat(ack)
                .containsEntry("v", 1)
                .containsEntry("commandId", "cmd-1")
                .containsEntry("accepted", true)
                .containsEntry("connectionId", "conn-1")
                .containsEntry("epoch", 1);

        Map<String, Object> result = all.get(resultIndex).frame();
        assertThat(result)
                .containsEntry("v", 1)
                .containsEntry("commandId", "cmd-1")
                .containsEntry("correlationId", "corr-1")
                .containsEntry("result", Map.of("echo", "hello"))
                .containsEntry("connectionId", "conn-1")
                .containsEntry("epoch", 1);
        assertThat(result).doesNotContainKey("error");

        int failIndex = indexOfType(all, "result", "cmd-2");
        Map<String, Object> failed = all.get(failIndex).frame();
        assertThat(failed.get("error")).isEqualTo(Map.of(
                "code", "E_DENIED", "message", "not allowed", "retryable", false));
        assertThat(failed.get("result")).isEqualTo(Map.of("error", Map.of(
                "code", "E_DENIED", "message", "not allowed", "retryable", false)));
    }

    @Test
    void rejectsStaleOrInvalidCommandFramesWithErrors() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        node = baseBuilder(transport).commandHandler(request -> CommandReply.success()).build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "command",
                "commandId", "stale-1",
                "targetAgentId", "agent-1",
                "operation", "echo",
                "args", Map.of(),
                "headers", Map.of(),
                "connectionId", "conn-old",
                "epoch", 99)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "command",
                "commandId", "invalid-1",
                "targetAgentId", "agent-1",
                "args", Map.of(),
                "headers", Map.of(),
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitUntil("two protocol errors",
                () -> transport.countOfType("error") == 2);
        assertThat(transport.countOfType("ack")).isZero();
        assertThat(transport.countOfType("result")).isZero();
        List<Map<String, Object>> errors = transport.sentOfType("error").stream()
                .map(FakeTransport.Sent::frame).toList();
        assertThat(errors).anySatisfy(error -> assertThat(error)
                .containsEntry("code", "E_CONFLICT")
                .containsEntry("commandId", "stale-1")
                .containsEntry("connectionId", "conn-1")
                .containsEntry("epoch", 1));
        assertThat(errors).anySatisfy(error -> assertThat(error)
                .containsEntry("code", "E_VALIDATION")
                .containsEntry("commandId", "invalid-1")
                .containsEntry("connectionId", "conn-1")
                .containsEntry("epoch", 1));
    }

    @Test
    void replaysBufferedEventsOnSubscribe() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        node = baseBuilder(transport).build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        node.publish(StreamEvent.of("e1", "s1", 1, Map.of("n", 1)));
        node.publish(StreamEvent.of("e2", "s1", 2, Map.of("n", 2)));
        node.publish(StreamEvent.of("e3", "s2", 1, Map.of("n", 3)));
        awaitUntil("three events sent", () -> transport.countOfType("event") == 3);

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "subscribe",
                "subscriptionId", "sub-1",
                "streamId", "s1",
                "sinceSeq", 1,
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitUntil("replay sent", () -> transport.countOfType("event") == 4);

        List<FakeTransport.Sent> events = transport.sentOfType("event");
        Map<String, Object> replay = events.get(3).frame();
        assertThat(replay)
                .containsEntry("eventId", "e2")
                .containsEntry("streamId", "s1")
                .containsEntry("sequence", 2)
                .containsEntry("payload", Map.of("n", 2))
                .containsEntry("connectionId", "conn-1")
                .containsEntry("epoch", 1);

        assertThatThrownBy(() -> node.publish(StreamEvent.of("e4", "s1", 2, Map.of())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sequence");
    }

    @Test
    void resendsUnackedEventsAfterReconnectButDropsAckedOnes() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        node = baseBuilder(transport).build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        node.publish(StreamEvent.of("e1", "s1", 1, Map.of("v", "a")));
        awaitUntil("first event", () -> transport.countOfType("event") == 1);

        transport.connections.get(0).listener.onClose(1013, "gateway_restart");
        awaitUntil("reconnected", () -> transport.connections.size() == 2
                && node.isEstablished() && node.epoch() == 2L);
        awaitUntil("event resent", () -> transport.countOfType("event") == 2);

        List<FakeTransport.Sent> events = transport.sentOfType("event");
        assertThat(events.get(1).frame())
                .containsEntry("eventId", "e1")
                .containsEntry("streamId", "s1")
                .containsEntry("sequence", 1)
                .containsEntry("connectionId", "conn-2")
                .containsEntry("epoch", 2);

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "event_ack",
                "eventId", "e1",
                "streamId", "s1",
                "sequence", 1,
                "connectionId", "conn-2",
                "epoch", 2)));
        transport.connections.get(1).listener.onClose(1013, "gateway_restart_again");
        awaitUntil("third connection", () -> transport.connections.size() == 3
                && node.isEstablished() && node.epoch() == 3L);
        sleep(150);
        assertThat(transport.countOfType("event")).isEqualTo(2);
    }

    @Test
    void reconnectsAfterStaleHeartbeatFramesAndHeartbeatTimeout() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 20, 70);
        node = baseBuilder(transport).build();
        node.start();
        awaitUntil("first connection", () -> transport.connections.size() == 1
                && node.isEstablished());
        awaitUntil("heartbeat sent", () -> transport.countOfType("heartbeat") >= 1);
        awaitUntil("reconnected after heartbeat timeout", () -> transport.connections.size() >= 2);

        assertThat(transport.sentOfType("heartbeat")).isNotEmpty();
        assertThat(node.state()).isIn(NodeState.DISCONNECTED, NodeState.CONNECTING,
                NodeState.HANDSHAKE, NodeState.ESTABLISHED);
    }

    @Test
    void reconnectsAfterHandshakeTimeout() {
        FakeTransport transport = new FakeTransport();
        node = baseBuilder(transport)
                .handshakeTimeout(Duration.ofMillis(60))
                .build();
        node.start();
        awaitUntil("first connection", () -> transport.connections.size() == 1);
        awaitUntil("second hello after handshake timeout",
                () -> transport.countOfType("hello") >= 2);
        assertThat(transport.connections.size()).isGreaterThanOrEqualTo(2);
    }

    @Test
    void fatalCloseStopsReconnecting() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        node = baseBuilder(transport).build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        transport.latest().listener.onClose(4401, "credential_revoked");
        assertThat(node.state()).isEqualTo(NodeState.STOPPED);
        node.start();
        sleep(150);
        assertThat(transport.connections).hasSize(1);
        assertThat(transport.countOfType("hello")).isEqualTo(1);
    }

    @Test
    void invokeSendsCommandRequestAndCompletesFromResult() {
        FakeTransport transport = new FakeTransport();
        AtomicReference<Map<String, Object>> captured = new AtomicReference<>();
        transport.onSend = sent -> {
            if ("hello".equals(sent.type())) {
                replyHelloAck(transport, sent, 60_000, 180_000);
                return;
            }
            if ("command.request".equals(sent.type())) {
                Map<String, Object> request = sent.frame();
                captured.set(request);
                String conn = (String) request.get("connectionId");
                long epoch = ((Number) request.get("epoch")).longValue();
                String correlationId = (String) request.get("correlationId");
                FakeTransport.Connection connection = transport.connections.get(sent.connectionIndex());
                transport.push(connection, JsonSupport.write(mapOf(
                        "v", 1,
                        "type", "command.accepted",
                        "commandId", "cmd-9",
                        "correlationId", correlationId,
                        "status", "ACCEPTED",
                        "connectionId", conn,
                        "epoch", epoch)));
                transport.push(connection, JsonSupport.write(mapOf(
                        "v", 1,
                        "type", "command.result",
                        "commandId", "cmd-9",
                        "correlationId", correlationId,
                        "result", Map.of("value", 2),
                        "connectionId", conn,
                        "epoch", epoch)));
            }
        };
        node = baseBuilder(transport).build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        CommandOptions options = CommandOptions.builder()
                .idempotencyKey("idem-7")
                .correlationId("corr-7")
                .headers(Map.of("trace", "t7"))
                .deadlineAt(Instant.parse("2026-01-01T01:00:00Z"))
                .build();
        CommandOutcome outcome = node.invoke("agent-2", "echo", Map.of("text", "hi"), options)
                .orTimeout(2, TimeUnit.SECONDS).join();

        assertThat(outcome.succeeded()).isTrue();
        assertThat(outcome.failed()).isFalse();
        assertThat(outcome.commandId()).isEqualTo("cmd-9");
        assertThat(outcome.correlationId()).isEqualTo("corr-7");
        assertThat(outcome.status()).isEqualTo("SUCCEEDED");
        assertThat(outcome.result()).containsEntry("value", 2);

        Map<String, Object> request = captured.get();
        assertThat(request)
                .containsEntry("v", 1)
                .containsEntry("type", "command.request")
                .containsEntry("connectionId", "conn-1")
                .containsEntry("epoch", 1)
                .containsEntry("correlationId", "corr-7")
                .containsEntry("targetAgentId", "agent-2")
                .containsEntry("operation", "echo")
                .containsEntry("args", Map.of("text", "hi"))
                .containsEntry("headers", Map.of("trace", "t7"))
                .containsEntry("idempotencyKey", "idem-7")
                .containsEntry("deadlineAt", "2026-01-01T01:00:00Z");
    }

    @Test
    void invokeFailsOnRejectedCommand() {
        FakeTransport transport = new FakeTransport();
        transport.onSend = sent -> {
            if ("hello".equals(sent.type())) {
                replyHelloAck(transport, sent, 60_000, 180_000);
            } else if ("command.request".equals(sent.type())) {
                Map<String, Object> request = sent.frame();
                transport.push(transport.connections.get(sent.connectionIndex()),
                        JsonSupport.write(mapOf(
                                "v", 1,
                                "type", "command.accepted",
                                "correlationId", request.get("correlationId"),
                                "status", "REJECTED",
                                "error", Map.of("code", "E_FORBIDDEN",
                                        "message", "not allowed", "retryable", false),
                                "connectionId", request.get("connectionId"),
                                "epoch", request.get("epoch"))));
            }
        };
        node = baseBuilder(transport).build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        Future<CommandOutcome> future = node.invoke("agent-2", "echo", Map.of());
        Throwable thrown = catchThrowable(() -> future.get(2, TimeUnit.SECONDS));
        assertThat(thrown).isInstanceOf(ExecutionException.class);
        LatticeException cause = (LatticeException) thrown.getCause();
        assertThat(cause.code()).isEqualTo("E_FORBIDDEN");
        assertThat(cause.retryable()).isFalse();
    }

    @Test
    void invokeFailsOnTimeoutDisconnectAndWhenDisconnected() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.onSend = sent -> {
            if ("hello".equals(sent.type())) {
                replyHelloAck(transport, sent, 60_000, 180_000);
            } else if ("command.request".equals(sent.type())) {
                Map<String, Object> request = sent.frame();
                transport.push(transport.connections.get(sent.connectionIndex()),
                        JsonSupport.write(mapOf(
                                "v", 1,
                                "type", "command.accepted",
                                "commandId", "cmd-hang",
                                "correlationId", request.get("correlationId"),
                                "status", "ACCEPTED",
                                "connectionId", request.get("connectionId"),
                                "epoch", request.get("epoch"))));
            }
        };
        node = baseBuilder(transport)
                .invokeTimeout(Duration.ofMillis(100))
                .build();

        Future<CommandOutcome> beforeStart = node.invoke("agent-2", "echo", Map.of());
        Throwable notConnected = catchThrowable(() -> beforeStart.get(1, TimeUnit.SECONDS));
        assertThat(((LatticeException) ((ExecutionException) notConnected).getCause()).code())
                .isEqualTo("E_UNAVAILABLE");

        node.start();
        awaitUntil("node established", node::isEstablished);

        Future<CommandOutcome> timedOut = node.invoke("agent-2", "echo", Map.of());
        Throwable timeout = catchThrowable(() -> timedOut.get(2, TimeUnit.SECONDS));
        assertThat(((LatticeException) ((ExecutionException) timeout).getCause()).code())
                .isEqualTo("E_UNKNOWN");

        Future<CommandOutcome> disconnected = node.invoke(
                "agent-2", "echo", Map.of(), CommandOptions.builder().correlationId("corr-d").build());
        transport.latest().listener.onClose(1013, "restart");
        Throwable disconnect = catchThrowable(() -> disconnected.get(2, TimeUnit.SECONDS));
        LatticeException disconnectCause = (LatticeException) ((ExecutionException) disconnect).getCause();
        assertThat(disconnectCause.code()).isEqualTo("E_UNAVAILABLE");
        assertThat(disconnectCause.retryable()).isTrue();
    }

    @Test
    void validatesCatalogBeforeResponding() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        node = baseBuilder(transport)
                .catalogHandler(request -> {
                    String sourceRef = request.sourceRef();
                    if (sourceRef == null) {
                        return List.of(OperationDescriptor.builder("ping").build());
                    }
                    return switch (sourceRef) {
                        case "dup" -> List.of(
                                OperationDescriptor.builder("echo").build(),
                                OperationDescriptor.builder("echo").build());
                        case "null" -> null;
                        case "handler-fails" -> {
                            throw new IllegalStateException("boom");
                        }
                        default -> List.of(OperationDescriptor.builder("ping").build());
                    };
                })
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        for (String sourceRef : List.of("dup", "null", "handler-fails", "minimal")) {
            transport.pushLatest(JsonSupport.write(mapOf(
                    "v", 1,
                    "type", "catalog.request",
                    "requestId", "req-" + sourceRef,
                    "sourceRef", sourceRef,
                    "connectionId", "conn-1",
                    "epoch", 1)));
        }
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "catalog.request",
                "requestId", "req-null-source",
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitUntil("five catalog responses", () -> transport.countOfType("catalog.response") == 5);

        Map<String, Map<String, Object>> responses = new LinkedHashMap<>();
        for (FakeTransport.Sent sent : transport.sentOfType("catalog.response")) {
            responses.put((String) sent.frame().get("requestId"), sent.frame());
        }
        Map<String, Object> duplicate = responses.get("req-dup");
        assertThat(duplicate.get("operations")).isEqualTo(List.of());
        assertThat(duplicate.get("error"))
                .asInstanceOf(org.assertj.core.api.InstanceOfAssertFactories.MAP)
                .containsEntry("code", "E_VALIDATION");
        assertThat(((Map<?, ?>) duplicate.get("error")).get("message").toString())
                .contains("duplicate operation name: echo");

        Map<String, Object> nullOperations = responses.get("req-null");
        assertThat(nullOperations.get("operations")).isEqualTo(List.of());
        assertThat(((Map<?, ?>) nullOperations.get("error")).get("code"))
                .isEqualTo("E_VALIDATION");
        assertThat(((Map<?, ?>) nullOperations.get("error")).get("message").toString())
                .contains("must not be null");

        Map<String, Object> handlerFailed = responses.get("req-handler-fails");
        assertThat(((Map<?, ?>) handlerFailed.get("error")).get("code"))
                .isEqualTo("E_UNAVAILABLE");

        Map<String, Object> minimal = responses.get("req-minimal");
        assertThat(minimal).doesNotContainKey("error");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> operations = (List<Map<String, Object>>) minimal.get("operations");
        assertThat(operations).hasSize(1);
        assertThat(operations.get(0))
                .containsEntry("name", "ping")
                .containsEntry("version", "v1")
                .containsEntry("description", "")
                .containsEntry("inputSchema", Map.of());

        Map<String, Object> nullSource = responses.get("req-null-source");
        assertThat(nullSource).doesNotContainKey("error");
        assertThat((List<?>) nullSource.get("operations")).hasSize(1);
    }

    @Test
    void strictModeValidatesProfileAndCatalogCompleteness() {
        FakeTransport profileTransport = new FakeTransport();
        assertThatThrownBy(() -> baseBuilder(profileTransport)
                .profile(AgentProfile.builder("agent-1", "worker").build())
                .validationMode(ValidationMode.STRICT)
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("description is required")
                .hasMessageContaining("instructions is required");

        AgentProfile completeProfile = AgentProfile.builder("agent-1", "worker")
                .description("line one")
                .instructions("detailed instructions")
                .build();
        assertThat(LatticeValidator.profileIssues(completeProfile, ValidationMode.PROTOCOL))
                .isEmpty();
        assertThat(LatticeValidator.profileIssues(completeProfile, ValidationMode.STRICT))
                .isEmpty();

        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        OperationDescriptor complete = OperationDescriptor.builder("echo")
                .description("Echo text")
                .inputSchema(Map.of("type", "object"))
                .outputSchema(Map.of("type", "object"))
                .sideEffect("READ")
                .timeoutMs(1000L)
                .build();
        node = baseBuilder(transport)
                .profile(completeProfile)
                .validationMode(ValidationMode.STRICT)
                .catalogHandler(request -> "good".equals(request.sourceRef())
                        ? List.of(complete)
                        : List.of(OperationDescriptor.builder("echo").build()))
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "catalog.request",
                "requestId", "req-bad",
                "sourceRef", "bad",
                "connectionId", "conn-1",
                "epoch", 1)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "catalog.request",
                "requestId", "req-good",
                "sourceRef", "good",
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitUntil("two catalog responses", () -> transport.countOfType("catalog.response") == 2);

        Map<String, Map<String, Object>> responses = new LinkedHashMap<>();
        for (FakeTransport.Sent sent : transport.sentOfType("catalog.response")) {
            responses.put((String) sent.frame().get("requestId"), sent.frame());
        }
        Map<String, Object> bad = responses.get("req-bad");
        assertThat(bad.get("operations")).isEqualTo(List.of());
        Map<?, ?> badError = (Map<?, ?>) bad.get("error");
        assertThat(badError.get("code")).isEqualTo("E_VALIDATION");
        String message = badError.get("message").toString();
        assertThat(message)
                .contains("description is required")
                .contains("inputSchema is required")
                .contains("outputSchema is required")
                .contains("sideEffect is required")
                .contains("timeoutMs is required");

        Map<String, Object> good = responses.get("req-good");
        assertThat(good).doesNotContainKey("error");
        assertThat((List<?>) good.get("operations")).hasSize(1);
    }

    @Test
    void builderValidatesGatewayUrlAndRequiredFields() {
        LatticeNode.Builder builder = LatticeNode.builder();
        assertThatThrownBy(() -> builder.gatewayUrl("ws://example.com/ws"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("wss");
        assertThatThrownBy(() -> builder.gatewayUrl("https://example.com"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> builder.gatewayUrl("wss://example.com/ws?token=1"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("query");
        assertThatThrownBy(() -> builder.gatewayUrl("ws://127.example.com/ws"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("wss");

        LatticeNode.Builder withDefaults = LatticeNode.builder()
                .gatewayUrl("wss://example.com")
                .credential(CredentialProvider.staticToken("secret"))
                .profile(AgentProfile.builder("agent-1").build());
        node = withDefaults.build();
        assertThat(node.gatewayUrl()).isEqualTo(URI.create("wss://example.com/ws/agent-gateway"));

        assertThatThrownBy(() -> LatticeNode.builder().gatewayUrl("ws://localhost:8080").build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("credential");
        assertThatThrownBy(() -> LatticeNode.builder()
                .gatewayUrl("ws://localhost:8080")
                .credential(CredentialProvider.staticToken("secret"))
                .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("profile");
    }

    @Test
    void handshakeFatalErrorStopsReconnecting() {
        FakeTransport transport = new FakeTransport();
        transport.onSend = sent -> {
            if ("hello".equals(sent.type())) {
                FakeTransport.Connection connection = transport.connections.get(sent.connectionIndex());
                transport.push(connection, JsonSupport.write(mapOf(
                        "v", 1, "type", "error", "code", "E_UNAUTHORIZED", "message", "denied")));
                connection.listener.onClose(4401, "UNAUTHORIZED");
            }
        };
        node = baseBuilder(transport).build();
        node.start();
        awaitUntil("node stopped after unauthorized hello", () -> node.state() == NodeState.STOPPED);
        sleep(120);
        assertThat(transport.connections).hasSize(1);
        node.start();
        sleep(80);
        assertThat(transport.connections).hasSize(1);

        FakeTransport unsupportedTransport = new FakeTransport();
        unsupportedTransport.onSend = sent -> {
            if ("hello".equals(sent.type())) {
                unsupportedTransport.push(
                        unsupportedTransport.connections.get(sent.connectionIndex()),
                        JsonSupport.write(mapOf(
                                "v", 1, "type", "error", "code", "E_UNSUPPORTED",
                                "message", "unsupported protocol")));
            }
        };
        try (LatticeNode unsupported = baseBuilder(unsupportedTransport).build()) {
            unsupported.start();
            awaitUntil("node stopped after unsupported hello",
                    () -> unsupported.state() == NodeState.STOPPED);
            sleep(120);
            assertThat(unsupportedTransport.connections).hasSize(1);
        }
    }

    @Test
    void minimalProfileHelloOmitsUnsetOptionalMaps() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        node = baseBuilder(transport)
                .profile(AgentProfile.builder("agent-1", "worker").build())
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);
        Map<String, Object> hello = transport.sentOfType("hello").get(0).frame();
        assertThat(hello).doesNotContainKeys(
                "description", "instructions", "capabilitySummary", "capabilities", "metadata");

        FakeTransport explicitTransport = new FakeTransport();
        autoHello(explicitTransport, 60_000, 180_000);
        try (LatticeNode explicit = baseBuilder(explicitTransport)
                .profile(AgentProfile.builder("agent-2", "worker")
                        .capabilitySummary(Map.of())
                        .metadata(Map.of())
                        .build())
                .build()) {
            explicit.start();
            awaitUntil("explicit node established", explicit::isEstablished);
            Map<String, Object> explicitHello = explicitTransport.sentOfType("hello").get(0).frame();
            assertThat(explicitHello)
                    .containsEntry("capabilitySummary", Map.of())
                    .containsEntry("capabilities", Map.of())
                    .containsEntry("metadata", Map.of());
        }
    }

    @Test
    void trimsInvokeCorrelationAndMapsNestedErrorPayloadAsSuccess() {
        FakeTransport transport = new FakeTransport();
        AtomicReference<Map<String, Object>> captured = new AtomicReference<>();
        transport.onSend = sent -> {
            if ("hello".equals(sent.type())) {
                replyHelloAck(transport, sent, 60_000, 180_000);
            } else if ("command.request".equals(sent.type())) {
                Map<String, Object> request = sent.frame();
                captured.set(request);
                transport.push(transport.connections.get(sent.connectionIndex()),
                        JsonSupport.write(mapOf(
                                "v", 1,
                                "type", "command.result",
                                "commandId", "cmd-nested",
                                "correlationId", request.get("correlationId"),
                                "result", Map.of("error", Map.of(
                                        "code", "E_SOFT_WARN", "message", "business warning")),
                                "connectionId", request.get("connectionId"),
                                "epoch", request.get("epoch"))));
            }
        };
        node = baseBuilder(transport).build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        CommandOutcome outcome = node.invoke("agent-2", " echo ", Map.of(),
                        CommandOptions.builder()
                                .correlationId(" corr-trim ")
                                .idempotencyKey(" idem-trim ")
                                .build())
                .orTimeout(2, TimeUnit.SECONDS).join();

        assertThat(captured.get())
                .containsEntry("operation", "echo")
                .containsEntry("correlationId", "corr-trim")
                .containsEntry("idempotencyKey", "idem-trim");
        assertThat(outcome.succeeded()).isTrue();
        assertThat(outcome.failed()).isFalse();
        assertThat(outcome.status()).isEqualTo("SUCCEEDED");
        assertThat(outcome.errorCode()).isNull();
        assertThat(outcome.result().get("error"))
                .isEqualTo(Map.of("code", "E_SOFT_WARN", "message", "business warning"));
    }

    @Test
    void errorFramesOnlyFailInvokeForCommandRequestFrames() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        node = baseBuilder(transport).build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        CompletableFuture<CommandOutcome> first = node.invoke("agent-2", "echo", Map.of(),
                CommandOptions.builder().correlationId("corr-a").build());
        awaitUntil("first command sent", () -> transport.countOfType("command.request") == 1);
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "error",
                "code", "E_CONFLICT",
                "message", "event rejected",
                "frameType", "event",
                "correlationId", "corr-a",
                "connectionId", "conn-1",
                "epoch", 1)));
        sleep(60);
        assertThat(first).isNotDone();
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "command.result",
                "commandId", "cmd-a",
                "correlationId", "corr-a",
                "result", Map.of("ok", true),
                "connectionId", "conn-1",
                "epoch", 1)));
        assertThat(first.orTimeout(2, TimeUnit.SECONDS).join().succeeded()).isTrue();

        CompletableFuture<CommandOutcome> second = node.invoke("agent-2", "echo", Map.of(),
                CommandOptions.builder().correlationId("corr-b").build());
        awaitUntil("second command sent", () -> transport.countOfType("command.request") == 2);
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "error",
                "code", "E_CONFLICT",
                "message", "stale command",
                "frameType", "command.request",
                "correlationId", "corr-b",
                "connectionId", "conn-1",
                "epoch", 1)));
        Throwable thrown = catchThrowable(() -> second.get(2, TimeUnit.SECONDS));
        assertThat(thrown).isInstanceOf(ExecutionException.class);
        assertThat(((LatticeException) thrown.getCause()).code()).isEqualTo("E_CONFLICT");
    }

    @Test
    void oversizedFramesFailExplicitly() {
        FakeTransport profileTransport = new FakeTransport();
        assertThatThrownBy(() -> baseBuilder(profileTransport)
                .profile(AgentProfile.builder("agent-1")
                        .metadata(Map.of("blob", "x".repeat(300_000)))
                        .build())
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("hello frame exceeds");

        FakeTransport eventTransport = new FakeTransport();
        autoHello(eventTransport, 60_000, 180_000);
        try (LatticeNode eventNode = baseBuilder(eventTransport).build()) {
            eventNode.start();
            awaitUntil("event node established", eventNode::isEstablished);
            assertThatThrownBy(() -> eventNode.publish(StreamEvent.of(
                    "big", "s1", 1, Map.of("blob", "x".repeat(300_000)))))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("event frame exceeds");
            eventNode.publish(StreamEvent.of("small", "s1", 1, Map.of("ok", true)));
            awaitUntil("small event sent", () -> eventTransport.countOfType("event") == 1);
        }

        FakeTransport catalogTransport = new FakeTransport();
        autoHello(catalogTransport, 60_000, 180_000);
        node = baseBuilder(catalogTransport)
                .catalogHandler(request -> List.of(OperationDescriptor.builder("huge")
                        .inputSchema(Map.of("type", "object", "blob", "x".repeat(300_000)))
                        .build()))
                .build();
        node.start();
        awaitUntil("catalog node established", node::isEstablished);
        catalogTransport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "catalog.request",
                "requestId", "req-huge",
                "sourceRef", "caller",
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitUntil("oversized catalog response", () -> catalogTransport.countOfType("catalog.response") == 1);
        Map<String, Object> response = catalogTransport.sentOfType("catalog.response").get(0).frame();
        assertThat(response.get("operations")).isEqualTo(List.of());
        Map<?, ?> error = (Map<?, ?>) response.get("error");
        assertThat(error.get("code")).isEqualTo("E_VALIDATION");
        assertThat(error.get("message").toString()).contains("catalog response exceeds");
    }

    @Test
    void closeDuringCredentialLookupDoesNotConnect() throws Exception {
        FakeTransport transport = new FakeTransport();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CredentialProvider provider = () -> {
            entered.countDown();
            try {
                release.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            return "node-secret-token";
        };
        node = baseBuilder(transport).credential(provider).build();
        Thread starter = Thread.ofVirtual().start(node::start);
        assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
        node.close();
        release.countDown();
        starter.join(2000);
        sleep(100);
        assertThat(transport.connections).isEmpty();
    }

    @Test
    void duplicateEventIdAfterAckIsRejected() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        node = baseBuilder(transport).build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        node.publish(StreamEvent.of("e1", "s1", 1, Map.of("n", 1)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "event_ack",
                "eventId", "e1",
                "streamId", "s1",
                "sequence", 1,
                "connectionId", "conn-1",
                "epoch", 1)));
        assertThatThrownBy(() -> node.publish(StreamEvent.of("e1", "s1", 2, Map.of("n", 2))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("duplicate eventId");
        node.publish(StreamEvent.of("e2", "s1", 2, Map.of("n", 3)));
        awaitUntil("two events sent", () -> transport.countOfType("event") == 2);
    }

    @Test
    void fatalCloseMapsPendingInvokeErrorCodes() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        node = baseBuilder(transport).build();
        node.start();
        awaitUntil("node established", node::isEstablished);
        Future<CommandOutcome> pending = node.invoke("agent-2", "echo", Map.of());
        transport.latest().listener.onClose(4409, "SUPERSEDED");
        Throwable superseded = catchThrowable(() -> pending.get(2, TimeUnit.SECONDS));
        LatticeException supersededCause =
                (LatticeException) ((ExecutionException) superseded).getCause();
        assertThat(supersededCause.code()).isEqualTo("E_UNAVAILABLE");
        assertThat(supersededCause.retryable()).isTrue();

        FakeTransport unsupportedTransport = new FakeTransport();
        autoHello(unsupportedTransport, 60_000, 180_000);
        try (LatticeNode unsupported = baseBuilder(unsupportedTransport).build()) {
            unsupported.start();
            awaitUntil("unsupported node established", unsupported::isEstablished);
            Future<CommandOutcome> other = unsupported.invoke("agent-2", "echo", Map.of());
            unsupportedTransport.latest().listener.onClose(4400, "UNSUPPORTED_PROTOCOL");
            Throwable thrown = catchThrowable(() -> other.get(2, TimeUnit.SECONDS));
            assertThat(((LatticeException) ((ExecutionException) thrown).getCause()).code())
                    .isEqualTo("E_UNSUPPORTED");
        }
    }

    @Test
    void pendingEventsAreScopedPerStream() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        node = baseBuilder(transport)
                .maxBufferedEvents(1)
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        node.publish(StreamEvent.of("e1", "s1", 1, Map.of("n", 1)));
        awaitUntil("first event sent", () -> transport.countOfType("event") == 1);
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "event_ack", "eventId", "e1", "streamId", "s1",
                "sequence", 1, "connectionId", "conn-1", "epoch", 1)));

        node.publish(StreamEvent.of("e1", "s2", 1, Map.of("n", 2)));
        awaitUntil("second event sent", () -> transport.countOfType("event") == 2);
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "event_ack", "eventId", "e1", "streamId", "s1",
                "sequence", 1, "connectionId", "conn-1", "epoch", 1)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "event_ack", "eventId", "e1",
                "sequence", 1, "connectionId", "conn-1", "epoch", 1)));
        node.publish(StreamEvent.of("e2", "s1", 2, Map.of("n", 3)));
        awaitUntil("third event sent", () -> transport.countOfType("event") == 3);

        transport.connections.get(0).listener.onClose(1013, "restart");
        awaitUntil("reconnected", () -> transport.connections.size() == 2
                && node.isEstablished() && node.epoch() == 2L);
        awaitUntil("unacked events resent", () -> transport.countOfType("event") == 5);

        List<String> resent = transport.sentOfType("event").subList(3, 5).stream()
                .map(sent -> sent.frame().get("streamId") + "/" + sent.frame().get("eventId"))
                .toList();
        assertThat(resent).containsExactly("s2/e1", "s1/e2");
    }

    @Test
    void invokePreflightRejectsOversizeWithoutRetryableFailure() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        node = baseBuilder(transport).build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        Future<CommandOutcome> future = node.invoke(
                "agent-2", "echo", Map.of("blob", "x".repeat(300_000)));
        Throwable thrown = catchThrowable(() -> future.get(1, TimeUnit.SECONDS));
        assertThat(thrown).isInstanceOf(ExecutionException.class);
        assertThat(thrown.getCause())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("command.request frame exceeds");
        assertThat(transport.countOfType("command.request")).isZero();

        FakeTransport offlineTransport = new FakeTransport();
        try (LatticeNode offline = baseBuilder(offlineTransport).build()) {
            Future<CommandOutcome> offlineFuture = offline.invoke(
                    "agent-2", "echo", Map.of("blob", "x".repeat(300_000)));
            Throwable offlineThrown = catchThrowable(() -> offlineFuture.get(1, TimeUnit.SECONDS));
            assertThat(offlineThrown.getCause())
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("command.request frame exceeds");
        }
    }

    @Test
    void resultBeforeAcceptedCompletesPendingWhenAcceptedArrives() throws Exception {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        node = baseBuilder(transport).build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        CompletableFuture<CommandOutcome> future = node.invoke("agent-2", "echo", Map.of(),
                CommandOptions.builder()
                        .correlationId("corr-retry")
                        .idempotencyKey("idem-r")
                        .build());
        awaitUntil("command sent", () -> transport.countOfType("command.request") == 1);
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "command.result",
                "commandId", "cmd-original",
                "correlationId", "corr-original",
                "result", Map.of("ok", true),
                "connectionId", "conn-1",
                "epoch", 1)));
        sleep(50);
        assertThat(future).isNotDone();
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "command.accepted",
                "commandId", "cmd-original",
                "correlationId", "corr-retry",
                "status", "ACCEPTED",
                "connectionId", "conn-1",
                "epoch", 1)));
        CommandOutcome outcome = future.get(2, TimeUnit.SECONDS);
        assertThat(outcome.succeeded()).isTrue();
        assertThat(outcome.commandId()).isEqualTo("cmd-original");
        assertThat(outcome.correlationId()).isEqualTo("corr-retry");
        assertThat(outcome.result()).containsEntry("ok", true);
    }

    @Test
    void aggregatedResultCompletesAllMatchedInvokes() throws Exception {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        node = baseBuilder(transport).build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        CompletableFuture<CommandOutcome> first = node.invoke("agent-2", "a", Map.of(),
                CommandOptions.builder().correlationId("corr-1").build());
        CompletableFuture<CommandOutcome> second = node.invoke("agent-2", "b", Map.of(),
                CommandOptions.builder().correlationId("corr-2").build());
        awaitUntil("two commands sent", () -> transport.countOfType("command.request") == 2);
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "command.accepted", "commandId", "cmd-1",
                "correlationId", "corr-1", "status", "ACCEPTED",
                "connectionId", "conn-1", "epoch", 1)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "command.accepted", "commandId", "cmd-2",
                "correlationId", "corr-2", "status", "ACCEPTED",
                "connectionId", "conn-1", "epoch", 1)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "command.result",
                "commandIds", List.of("cmd-1", "cmd-2"),
                "result", Map.of("both", true),
                "connectionId", "conn-1", "epoch", 1)));

        CommandOutcome firstOutcome = first.get(2, TimeUnit.SECONDS);
        CommandOutcome secondOutcome = second.get(2, TimeUnit.SECONDS);
        assertThat(firstOutcome.succeeded()).isTrue();
        assertThat(firstOutcome.commandId()).isEqualTo("cmd-1");
        assertThat(firstOutcome.result()).containsEntry("both", true);
        assertThat(secondOutcome.succeeded()).isTrue();
        assertThat(secondOutcome.commandId()).isEqualTo("cmd-2");
        assertThat(secondOutcome.result()).containsEntry("both", true);
    }

    @Test
    void acceptedThenResultThenSecondAcceptedCompletesBoth() throws Exception {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        node = baseBuilder(transport).build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        CompletableFuture<CommandOutcome> first = node.invoke("agent-2", "echo", Map.of(),
                CommandOptions.builder().correlationId("corr-a").idempotencyKey("idem-y").build());
        CompletableFuture<CommandOutcome> second = node.invoke("agent-2", "echo", Map.of(),
                CommandOptions.builder().correlationId("corr-b").idempotencyKey("idem-y").build());
        awaitUntil("two commands sent", () -> transport.countOfType("command.request") == 2);
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "command.accepted", "commandId", "cmd-late",
                "correlationId", "corr-a", "status", "ACCEPTED",
                "connectionId", "conn-1", "epoch", 1)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "command.result", "commandId", "cmd-late",
                "correlationId", "corr-a", "result", Map.of("ok", true),
                "connectionId", "conn-1", "epoch", 1)));
        assertThat(first.get(2, TimeUnit.SECONDS).succeeded()).isTrue();
        sleep(50);
        assertThat(second).isNotDone();
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "command.accepted", "commandId", "cmd-late",
                "correlationId", "corr-b", "status", "ACCEPTED",
                "connectionId", "conn-1", "epoch", 1)));
        CommandOutcome secondOutcome = second.get(2, TimeUnit.SECONDS);
        assertThat(secondOutcome.succeeded()).isTrue();
        assertThat(secondOutcome.correlationId()).isEqualTo("corr-b");
        assertThat(secondOutcome.result()).containsEntry("ok", true);
    }

    @Test
    void duplicateInFlightInvokesWithSameIdempotencyKeyCompleteTogether() throws Exception {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        node = baseBuilder(transport).build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        CompletableFuture<CommandOutcome> first = node.invoke("agent-2", "echo", Map.of(),
                CommandOptions.builder().correlationId("corr-a").idempotencyKey("idem-x").build());
        CompletableFuture<CommandOutcome> second = node.invoke("agent-2", "echo", Map.of(),
                CommandOptions.builder().correlationId("corr-b").idempotencyKey("idem-x").build());
        awaitUntil("two commands sent", () -> transport.countOfType("command.request") == 2);
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "command.accepted", "commandId", "cmd-same",
                "correlationId", "corr-a", "status", "ACCEPTED",
                "connectionId", "conn-1", "epoch", 1)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "command.accepted", "commandId", "cmd-same",
                "correlationId", "corr-b", "status", "ACCEPTED",
                "connectionId", "conn-1", "epoch", 1)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "command.result", "commandId", "cmd-same",
                "result", Map.of("ok", true),
                "connectionId", "conn-1", "epoch", 1)));

        assertThat(first.get(2, TimeUnit.SECONDS).correlationId()).isEqualTo("corr-a");
        assertThat(second.get(2, TimeUnit.SECONDS).correlationId()).isEqualTo("corr-b");
    }

    @Test
    void eventErrorFrameClearsPendingAndInvokesHandler() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        List<StreamEvent> failedEvents = new ArrayList<>();
        List<LatticeException> failures = new ArrayList<>();
        node = baseBuilder(transport)
                .eventErrorHandler((event, error) -> {
                    failedEvents.add(event);
                    failures.add(error);
                })
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        node.publish(StreamEvent.of("e1", "s1", 1, Map.of("n", 1)));
        awaitUntil("event sent", () -> transport.countOfType("event") == 1);
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "error",
                "code", "E_CONFLICT",
                "message", "event conflict",
                "frameType", "event",
                "eventId", "e1",
                "streamId", "s1",
                "connectionId", "conn-1",
                "epoch", 1)));

        assertThat(failedEvents).hasSize(1);
        assertThat(failedEvents.get(0).eventId()).isEqualTo("e1");
        assertThat(failures.get(0).code()).isEqualTo("E_CONFLICT");

        transport.connections.get(0).listener.onClose(1013, "restart");
        awaitUntil("reconnected", () -> transport.connections.size() == 2
                && node.isEstablished() && node.epoch() == 2L);
        sleep(100);
        assertThat(transport.countOfType("event")).isEqualTo(1);
        node.publish(StreamEvent.of("e2", "s1", 2, Map.of("n", 2)));
        awaitUntil("new event sent", () -> transport.countOfType("event") == 2);
    }

    @Test
    void normalCompletedResultsDoNotEvictEarlyResultCache() throws Exception {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        node = baseBuilder(transport).build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        CompletableFuture<CommandOutcome> early = node.invoke("agent-2", "early", Map.of(),
                CommandOptions.builder().correlationId("corr-early").build());
        awaitUntil("early command sent", () -> transport.countOfType("command.request") == 1);
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "command.result",
                "commandId", "cmd-early",
                "correlationId", "corr-old",
                "result", Map.of("early", true),
                "connectionId", "conn-1",
                "epoch", 1)));
        sleep(30);
        assertThat(early).isNotDone();

        int normalCount = 260;
        List<CompletableFuture<CommandOutcome>> normal = new ArrayList<>();
        for (int i = 0; i < normalCount; i++) {
            normal.add(node.invoke("agent-2", "op", Map.of(),
                    CommandOptions.builder().correlationId("corr-normal-" + i).build()));
        }
        awaitUntil("normal commands sent",
                () -> transport.countOfType("command.request") == normalCount + 1);
        for (int i = 0; i < normalCount; i++) {
            transport.pushLatest(JsonSupport.write(mapOf(
                    "v", 1,
                    "type", "command.result",
                    "commandId", "cmd-normal-" + i,
                    "correlationId", "corr-normal-" + i,
                    "result", Map.of("ok", true),
                    "connectionId", "conn-1",
                    "epoch", 1)));
        }
        for (CompletableFuture<CommandOutcome> future : normal) {
            assertThat(future.get(2, TimeUnit.SECONDS).succeeded()).isTrue();
        }

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "command.accepted",
                "commandId", "cmd-early",
                "correlationId", "corr-early",
                "status", "ACCEPTED",
                "connectionId", "conn-1",
                "epoch", 1)));
        CommandOutcome outcome = early.get(2, TimeUnit.SECONDS);
        assertThat(outcome.succeeded()).isTrue();
        assertThat(outcome.result()).containsEntry("early", true);
    }

    @Test
    void customEventReplayHandlerReplacesBufferReplay() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        List<SubscribeRequest> requests = new CopyOnWriteArrayList<>();
        List<Boolean> outcomes = new CopyOnWriteArrayList<>();
        node = baseBuilder(transport)
                .eventReplayHandler((request, sink) -> {
                    requests.add(request);
                    if ("sub-1".equals(request.subscriptionId())) {
                        outcomes.add(sink.send(StreamEvent.of("db-2", "s1", 2, Map.of("n", 2))));
                        outcomes.add(sink.send(StreamEvent.of("db-3", "s1", 3, Map.of("n", 3))));
                    }
                })
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        node.publish(StreamEvent.of("live-1", "s1", 1, Map.of("n", 1)));
        awaitUntil("live event sent", () -> transport.countOfType("event") == 1);

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "subscribe",
                "subscriptionId", "sub-1",
                "streamId", "s1",
                "sinceSeq", 0,
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitUntil("custom replay events sent",
                () -> requests.size() == 1 && transport.countOfType("event") == 3);

        assertThat(outcomes).containsExactly(true, true);
        SubscribeRequest first = requests.get(0);
        assertThat(first.subscriptionId()).isEqualTo("sub-1");
        assertThat(first.streamId()).isEqualTo("s1");
        assertThat(first.sinceSeq()).isZero();
        assertThat(first.connectionId()).isEqualTo("conn-1");
        assertThat(first.epoch()).isEqualTo(1L);
        assertThat(first.raw())
                .containsEntry("type", "subscribe")
                .containsEntry("subscriptionId", "sub-1")
                .containsEntry("streamId", "s1")
                .containsEntry("connectionId", "conn-1")
                .containsEntry("epoch", 1);
        assertThat(((Number) first.raw().get("sinceSeq")).intValue()).isZero();
        assertThatThrownBy(() -> first.raw().put("x", 1))
                .isInstanceOf(UnsupportedOperationException.class);

        List<FakeTransport.Sent> events = transport.sentOfType("event");
        assertThat(events).hasSize(3);
        assertThat(events.get(0).frame()).containsEntry("eventId", "live-1");
        assertThat(events.get(1).frame())
                .containsEntry("eventId", "db-2")
                .containsEntry("streamId", "s1")
                .containsEntry("sequence", 2)
                .containsEntry("payload", Map.of("n", 2))
                .containsEntry("connectionId", "conn-1")
                .containsEntry("epoch", 1);
        assertThat(events.get(2).frame())
                .containsEntry("eventId", "db-3")
                .containsEntry("streamId", "s1")
                .containsEntry("sequence", 3)
                .containsEntry("connectionId", "conn-1")
                .containsEntry("epoch", 1);
        assertThat(events.stream().map(sent -> sent.frame().get("eventId")))
                .containsExactly("live-1", "db-2", "db-3");

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "subscribe",
                "subscriptionId", "sub-2",
                "streamId", "s2",
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitUntil("second replay handler call", () -> requests.size() == 2);
        SubscribeRequest second = requests.get(1);
        assertThat(second.subscriptionId()).isEqualTo("sub-2");
        assertThat(second.streamId()).isEqualTo("s2");
        assertThat(second.sinceSeq()).isZero();
        assertThat(second.raw()).doesNotContainKey("sinceSeq");
    }

    @Test
    void eventReplaySinkValidatesAndRejectsInvalidEvents() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        List<String> outcomes = new CopyOnWriteArrayList<>();
        CountDownLatch done = new CountDownLatch(1);
        node = baseBuilder(transport)
                .eventReplayHandler((request, sink) -> {
                    outcomes.add(sendOutcome(sink, null));
                    outcomes.add(sendOutcome(sink,
                            StreamEvent.of("wrong-stream", "other", 1, Map.of())));
                    outcomes.add(sendOutcome(sink,
                            StreamEvent.of("cursor-1", "s1", 1, Map.of())));
                    outcomes.add(sendOutcome(sink,
                            StreamEvent.of("ok-2", "s1", 2, Map.of("n", 2))));
                    outcomes.add(sendOutcome(sink,
                            StreamEvent.of("dup-2", "s1", 2, Map.of("n", 99))));
                    outcomes.add(sendOutcome(sink,
                            StreamEvent.of("back-1", "s1", 1, Map.of())));
                    outcomes.add(sendOutcome(sink,
                            StreamEvent.of("bad-3", "s1", 3,
                                    Map.of("bad", new UnserializablePayload()))));
                    outcomes.add(sendOutcome(sink, StreamEvent.of("big-4", "s1", 4,
                            Map.of("blob", "x".repeat(LatticeProtocol.MAX_FRAME_BYTES + 1024)))));
                    outcomes.add(sendOutcome(sink,
                            StreamEvent.of("ok-5", "s1", 5, Map.of("n", 5))));
                    done.countDown();
                })
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "subscribe",
                "subscriptionId", "sub-invalid",
                "streamId", "s1",
                "sinceSeq", 1,
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitLatch(done);

        assertThat(outcomes).containsExactly(
                "invalid", "invalid", "invalid", "sent", "invalid", "invalid",
                "invalid", "invalid", "sent");
        List<FakeTransport.Sent> events = transport.sentOfType("event");
        assertThat(events).hasSize(2);
        assertThat(events.get(0).frame())
                .containsEntry("eventId", "ok-2")
                .containsEntry("sequence", 2);
        assertThat(events.get(1).frame())
                .containsEntry("eventId", "ok-5")
                .containsEntry("sequence", 5);
        assertThat(transport.countOfType("error")).isZero();
    }

    @Test
    void unsubscribeCancelsEventReplayAndRejectsLaterSends() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        AtomicReference<EventReplaySink> sinkRef = new AtomicReference<>();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(1);
        AtomicReference<String> outcomeAfterCancel = new AtomicReference<>();
        node = baseBuilder(transport)
                .eventReplayHandler((request, sink) -> {
                    sinkRef.set(sink);
                    started.countDown();
                    awaitCancelled(sink);
                    outcomeAfterCancel.set(sendOutcome(sink,
                            StreamEvent.of("late", "s1", 2, Map.of())));
                    finished.countDown();
                })
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "subscribe",
                "subscriptionId", "sub-u",
                "streamId", "s1",
                "sinceSeq", 1,
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitLatch(started);

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "catalog.request",
                "requestId", "req-while-replay-blocked",
                "sourceRef", "caller-api",
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitUntil("catalog response while replay handler is blocked",
                () -> transport.countOfType("catalog.response") == 1);
        assertThat(finished.getCount()).isEqualTo(1);

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "unsubscribe",
                "subscriptionId", "sub-u",
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitUntil("replay cancelled", () -> sinkRef.get().isCancelled());
        String direct = sendOutcome(sinkRef.get(),
                StreamEvent.of("late-direct", "s1", 3, Map.of()));
        String cancelledNull = sendOutcome(sinkRef.get(), null);
        String cancelledWrongStream = sendOutcome(sinkRef.get(),
                StreamEvent.of("wrong", "other", 9, Map.of()));
        String cancelledOversized = sendOutcome(sinkRef.get(),
                StreamEvent.of("big", "s1", 9,
                        Map.of("blob", "x".repeat(LatticeProtocol.MAX_FRAME_BYTES + 1024))));
        awaitLatch(finished);

        assertThat(direct).isEqualTo("cancelled");
        assertThat(cancelledNull).isEqualTo("cancelled");
        assertThat(cancelledWrongStream).isEqualTo("cancelled");
        assertThat(cancelledOversized).isEqualTo("cancelled");
        assertThat(outcomeAfterCancel.get()).isEqualTo("cancelled");
        assertThat(transport.countOfType("event")).isZero();
    }

    @Test
    void reconnectCancelsOldReplayAndNewSubscriptionUsesNewConnection() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        List<SubscribeRequest> requests = new CopyOnWriteArrayList<>();
        AtomicInteger calls = new AtomicInteger();
        AtomicReference<EventReplaySink> firstSink = new AtomicReference<>();
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        CountDownLatch firstFinished = new CountDownLatch(1);
        AtomicReference<String> oldLate = new AtomicReference<>();
        AtomicReference<String> newSend = new AtomicReference<>();
        node = baseBuilder(transport)
                .eventReplayHandler((request, sink) -> {
                    requests.add(request);
                    if (calls.incrementAndGet() == 1) {
                        firstSink.set(sink);
                        firstStarted.countDown();
                        awaitLatch(releaseFirst);
                        oldLate.set(sendOutcome(sink,
                                StreamEvent.of("old-late", "s1", 1, Map.of())));
                        firstFinished.countDown();
                    } else {
                        newSend.set(sendOutcome(sink,
                                StreamEvent.of("new-1", "s1", 1, Map.of("fresh", true))));
                    }
                })
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "subscribe",
                "subscriptionId", "sub-old",
                "streamId", "s1",
                "sinceSeq", 0,
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitLatch(firstStarted);

        transport.connections.get(0).listener.onClose(1013, "gateway_restart");
        awaitUntil("old replay cancelled", () -> firstSink.get().isCancelled());
        releaseFirst.countDown();
        awaitLatch(firstFinished);

        awaitUntil("reconnected", () -> transport.connections.size() == 2
                && node.isEstablished() && node.epoch() == 2L);
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "subscribe",
                "subscriptionId", "sub-new",
                "streamId", "s1",
                "sinceSeq", 0,
                "connectionId", "conn-2",
                "epoch", 2)));
        awaitUntil("new replay sent", () -> requests.size() == 2
                && transport.countOfType("event") == 1);

        assertThat(oldLate.get()).isEqualTo("cancelled");
        assertThat(newSend.get()).isEqualTo("sent");
        assertThat(requests.get(0).connectionId()).isEqualTo("conn-1");
        assertThat(requests.get(0).epoch()).isEqualTo(1L);
        assertThat(requests.get(1).connectionId()).isEqualTo("conn-2");
        assertThat(requests.get(1).epoch()).isEqualTo(2L);
        Map<String, Object> event = transport.sentOfType("event").get(0).frame();
        assertThat(event)
                .containsEntry("eventId", "new-1")
                .containsEntry("streamId", "s1")
                .containsEntry("sequence", 1)
                .containsEntry("connectionId", "conn-2")
                .containsEntry("epoch", 2);
    }

    @Test
    void sameSubscriptionIdReplacementCancelsPreviousReplay() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        AtomicInteger calls = new AtomicInteger();
        AtomicReference<EventReplaySink> firstSink = new AtomicReference<>();
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        CountDownLatch firstFinished = new CountDownLatch(1);
        AtomicReference<String> firstLate = new AtomicReference<>();
        AtomicReference<String> secondOutcome = new AtomicReference<>();
        node = baseBuilder(transport)
                .eventReplayHandler((request, sink) -> {
                    if (calls.incrementAndGet() == 1) {
                        firstSink.set(sink);
                        firstStarted.countDown();
                        awaitLatch(releaseFirst);
                        firstLate.set(sendOutcome(sink,
                                StreamEvent.of("first-late", "s1", 1, Map.of())));
                        firstFinished.countDown();
                    } else {
                        secondOutcome.set(sendOutcome(sink,
                                StreamEvent.of("second-1", "s1", 1, Map.of("second", true))));
                    }
                })
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        Map<String, Object> subscribe = mapOf(
                "v", 1,
                "type", "subscribe",
                "subscriptionId", "sub-same",
                "streamId", "s1",
                "sinceSeq", 0,
                "connectionId", "conn-1",
                "epoch", 1);
        transport.pushLatest(JsonSupport.write(subscribe));
        awaitLatch(firstStarted);
        transport.pushLatest(JsonSupport.write(subscribe));
        awaitUntil("replacement replay sends", () -> firstSink.get().isCancelled()
                && secondOutcome.get() != null && transport.countOfType("event") == 1);
        releaseFirst.countDown();
        awaitLatch(firstFinished);

        assertThat(firstLate.get()).isEqualTo("cancelled");
        assertThat(secondOutcome.get()).isEqualTo("sent");
        List<FakeTransport.Sent> events = transport.sentOfType("event");
        assertThat(events).hasSize(1);
        assertThat(events.get(0).frame())
                .containsEntry("eventId", "second-1")
                .containsEntry("streamId", "s1");
    }

    @Test
    void fatalCloseCancelsEventReplay() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        AtomicReference<EventReplaySink> sinkRef = new AtomicReference<>();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(1);
        AtomicReference<String> lateOutcome = new AtomicReference<>();
        node = baseBuilder(transport)
                .eventReplayHandler((request, sink) -> {
                    sinkRef.set(sink);
                    started.countDown();
                    awaitCancelled(sink);
                    lateOutcome.set(sendOutcome(sink,
                            StreamEvent.of("late-fatal", "s1", 1, Map.of())));
                    finished.countDown();
                })
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "subscribe",
                "subscriptionId", "sub-fatal",
                "streamId", "s1",
                "sinceSeq", 0,
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitLatch(started);

        transport.connections.get(0).listener.onClose(4401, "UNAUTHORIZED");
        awaitUntil("replay cancelled on fatal close", () -> sinkRef.get().isCancelled());
        awaitLatch(finished);

        assertThat(lateOutcome.get()).isEqualTo("cancelled");
        assertThat(transport.countOfType("event")).isZero();
        assertThat(node.state()).isEqualTo(NodeState.STOPPED);
    }

    @Test
    void sinkIsCancelledAfterReplayHandlerReturns() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        AtomicReference<EventReplaySink> sinkRef = new AtomicReference<>();
        node = baseBuilder(transport)
                .eventReplayHandler((request, sink) -> sinkRef.set(sink))
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "subscribe",
                "subscriptionId", "sub-return",
                "streamId", "s1",
                "sinceSeq", 0,
                "connectionId", "conn-1",
                "epoch", 1)));

        awaitUntil("handler captured sink", () -> sinkRef.get() != null);
        awaitUntil("sink cancelled after handler returned", () -> sinkRef.get().isCancelled());
        assertThat(sendOutcome(sinkRef.get(),
                StreamEvent.of("late-return", "s1", 1, Map.of()))).isEqualTo("cancelled");
        assertThat(transport.countOfType("event")).isZero();
    }

    @Test
    void invalidSubscribeDoesNotInvokeReplayHandler() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        AtomicInteger calls = new AtomicInteger();
        node = baseBuilder(transport)
                .eventReplayHandler((request, sink) -> calls.incrementAndGet())
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "subscribe",
                "subscriptionId", "sub-missing-stream",
                "connectionId", "conn-1",
                "epoch", 1)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "subscribe",
                "subscriptionId", "sub-negative",
                "streamId", "s1",
                "sinceSeq", -1,
                "connectionId", "conn-1",
                "epoch", 1)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "subscribe",
                "subscriptionId", "sub-stale",
                "streamId", "s1",
                "sinceSeq", 0,
                "connectionId", "conn-old",
                "epoch", 9)));
        awaitUntil("three subscribe errors", () -> transport.countOfType("error") == 3);

        assertThat(calls.get()).isZero();
        assertThat(transport.sentOfType("error").stream()
                .map(sent -> sent.frame().get("code")))
                .containsExactly("E_VALIDATION", "E_VALIDATION", "E_CONFLICT");

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "subscribe",
                "subscriptionId", "sub-valid",
                "streamId", "s1",
                "sinceSeq", 0,
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitUntil("valid subscription invokes handler", () -> calls.get() == 1);
    }

    @Test
    void closeCancelsEventReplay() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        AtomicReference<EventReplaySink> sinkRef = new AtomicReference<>();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(1);
        CountDownLatch neverCounted = new CountDownLatch(1);
        AtomicReference<String> lateOutcome = new AtomicReference<>();
        node = baseBuilder(transport)
                .eventReplayHandler((request, sink) -> {
                    sinkRef.set(sink);
                    started.countDown();
                    try {
                        neverCounted.await(2, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    } finally {
                        lateOutcome.set(sendOutcome(sink,
                                StreamEvent.of("late-close", "s1", 1, Map.of())));
                        finished.countDown();
                    }
                })
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "subscribe",
                "subscriptionId", "sub-close",
                "streamId", "s1",
                "sinceSeq", 0,
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitLatch(started);

        node.close();
        awaitUntil("replay cancelled on close", () -> sinkRef.get().isCancelled());
        awaitLatch(finished);

        assertThat(lateOutcome.get()).isEqualTo("cancelled");
        assertThat(transport.countOfType("event")).isZero();
    }

    @Test
    void eventReplayHandlerExceptionDoesNotDisruptConnection() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        AtomicInteger calls = new AtomicInteger();
        CountDownLatch failed = new CountDownLatch(1);
        AtomicReference<EventReplaySink> failedSink = new AtomicReference<>();
        AtomicReference<String> secondOutcome = new AtomicReference<>();
        node = baseBuilder(transport)
                .eventReplayHandler((request, sink) -> {
                    if (calls.incrementAndGet() == 1) {
                        failedSink.set(sink);
                        failed.countDown();
                        throw new IllegalStateException("replay failed");
                    }
                    secondOutcome.set(sendOutcome(sink,
                            StreamEvent.of("after-error", "s1", 1, Map.of("ok", true))));
                })
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "subscribe",
                "subscriptionId", "sub-error",
                "streamId", "s1",
                "sinceSeq", 0,
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitLatch(failed);
        awaitUntil("sink cancelled after handler exception",
                () -> failedSink.get().isCancelled());
        assertThat(sendOutcome(failedSink.get(),
                StreamEvent.of("late-error", "s1", 1, Map.of()))).isEqualTo("cancelled");

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "catalog.request",
                "requestId", "req-1",
                "sourceRef", "caller-api",
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitUntil("catalog continues after handler error",
                () -> transport.countOfType("catalog.response") == 1);
        assertThat(node.isEstablished()).isTrue();
        assertThat(transport.countOfType("error")).isZero();

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "subscribe",
                "subscriptionId", "sub-after-error",
                "streamId", "s1",
                "sinceSeq", 0,
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitUntil("second replay works after handler error",
                () -> secondOutcome.get() != null && transport.countOfType("event") == 1);
        assertThat(secondOutcome.get()).isEqualTo("sent");
        assertThat(transport.sentOfType("event").get(0).frame())
                .containsEntry("eventId", "after-error")
                .containsEntry("connectionId", "conn-1");
    }

    @Test
    void afterResultRunsAfterResultFrameForSuccessFailureAndOversizedReplies() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        AtomicInteger callbacks = new AtomicInteger();
        node = baseBuilder(transport)
                .commandHandler(request -> switch (request.commandId()) {
                    case "cmd-ok" -> CommandReply.success(Map.of("ok", true))
                            .withAfterResult(() -> {
                                callbacks.incrementAndGet();
                                node.publish(StreamEvent.of("after-ok", "s1", 1,
                                        Map.of("after", "ok")));
                            });
                    case "cmd-fail" -> CommandReply.failure("E_TEST", "failed", false,
                                    Map.of("accepted", false))
                            .withAfterResult(() -> {
                                callbacks.incrementAndGet();
                                node.publish(StreamEvent.of("after-fail", "s2", 1,
                                        Map.of("after", "fail")));
                            });
                    case "cmd-big" -> CommandReply.success(Map.of("blob",
                                    "x".repeat(LatticeProtocol.MAX_FRAME_BYTES + 1024)))
                            .withAfterResult(() -> {
                                callbacks.incrementAndGet();
                                node.publish(StreamEvent.of("after-big", "s3", 1,
                                        Map.of("after", "big")));
                            });
                    default -> CommandReply.success();
                })
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        for (String commandId : List.of("cmd-ok", "cmd-fail", "cmd-big")) {
            transport.pushLatest(JsonSupport.write(mapOf(
                    "v", 1,
                    "type", "command",
                    "commandId", commandId,
                    "correlationId", "corr-" + commandId,
                    "targetAgentId", "agent-1",
                    "operation", "op",
                    "args", Map.of(),
                    "headers", Map.of(),
                    "connectionId", "conn-1",
                    "epoch", 1)));
        }
        awaitUntil("all results and callbacks sent", () -> callbacks.get() == 3
                && transport.countOfType("result") == 3
                && transport.countOfType("event") == 3);

        List<FakeTransport.Sent> all = transport.sent;
        for (String[] pair : List.of(
                new String[]{"cmd-ok", "after-ok"},
                new String[]{"cmd-fail", "after-fail"},
                new String[]{"cmd-big", "after-big"})) {
            int ackIndex = indexOfType(all, "ack", pair[0]);
            int resultIndex = indexOfType(all, "result", pair[0]);
            int eventIndex = indexOfEvent(all, pair[1]);
            assertThat(ackIndex).isGreaterThanOrEqualTo(0);
            assertThat(resultIndex).isGreaterThan(ackIndex);
            assertThat(eventIndex).isGreaterThan(resultIndex);
        }

        Map<String, Object> okResult =
                all.get(indexOfType(all, "result", "cmd-ok")).frame();
        assertThat(okResult).containsEntry("result", Map.of("ok", true));
        assertThat(okResult).doesNotContainKey("error");

        Map<String, Object> failedResult =
                all.get(indexOfType(all, "result", "cmd-fail")).frame();
        assertThat(failedResult.get("error")).isEqualTo(Map.of(
                "code", "E_TEST", "message", "failed", "retryable", false));
        @SuppressWarnings("unchecked")
        Map<String, Object> failedPayload = (Map<String, Object>) failedResult.get("result");
        assertThat(failedPayload).containsEntry("accepted", false);

        Map<String, Object> bigResult =
                all.get(indexOfType(all, "result", "cmd-big")).frame();
        @SuppressWarnings("unchecked")
        Map<String, Object> bigError = (Map<String, Object>) bigResult.get("error");
        assertThat(bigError).containsEntry("code", "E_VALIDATION");
        assertThat((String) bigError.get("message")).contains("exceeds max frame size");

        List<Object> eventIds = transport.sentOfType("event").stream()
                .map(sent -> sent.frame().get("eventId"))
                .toList();
        assertThat(eventIds).containsExactlyInAnyOrder(
                "after-ok", "after-fail", "after-big");
    }

    @Test
    void afterResultExceptionIsLoggedAndDoesNotBreakLaterCommands() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        AtomicInteger callbacks = new AtomicInteger();
        node = baseBuilder(transport)
                .commandHandler(request -> {
                    if ("cmd-boom".equals(request.commandId())) {
                        return CommandReply.success(Map.of("ok", true))
                                .withAfterResult(() -> {
                                    callbacks.incrementAndGet();
                                    throw new IllegalStateException("afterResult boom");
                                });
                    }
                    return CommandReply.success(Map.of("ok", true))
                            .withAfterResult(() -> {
                                callbacks.incrementAndGet();
                                node.publish(StreamEvent.of("after-next", "s1", 1, Map.of()));
                            });
                })
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "command",
                "commandId", "cmd-boom",
                "correlationId", "corr-boom",
                "targetAgentId", "agent-1",
                "operation", "op",
                "args", Map.of(),
                "headers", Map.of(),
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitUntil("first command result and callback",
                () -> transport.countOfType("result") == 1 && callbacks.get() == 1);
        assertThat(node.isEstablished()).isTrue();

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "command",
                "commandId", "cmd-next",
                "correlationId", "corr-next",
                "targetAgentId", "agent-1",
                "operation", "op",
                "args", Map.of(),
                "headers", Map.of(),
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitUntil("later command result and event",
                () -> transport.countOfType("result") == 2
                        && transport.countOfType("event") == 1 && callbacks.get() == 2);

        assertThat(node.isEstablished()).isTrue();
        assertThat(transport.sentOfType("result"))
                .extracting(sent -> sent.frame().get("commandId"))
                .containsExactlyInAnyOrder("cmd-boom", "cmd-next");
        assertThat(transport.sentOfType("event").get(0).frame())
                .containsEntry("eventId", "after-next");
    }

    @Test
    void commandHandlerFailureOrNullReplyHasNoAfterResultEffects() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        node = baseBuilder(transport)
                .commandHandler(request -> {
                    if ("cmd-throw".equals(request.commandId())) {
                        throw new IllegalStateException("handler boom");
                    }
                    return null;
                })
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        for (String commandId : List.of("cmd-throw", "cmd-null")) {
            transport.pushLatest(JsonSupport.write(mapOf(
                    "v", 1,
                    "type", "command",
                    "commandId", commandId,
                    "correlationId", "corr-" + commandId,
                    "targetAgentId", "agent-1",
                    "operation", "op",
                    "args", Map.of(),
                    "headers", Map.of(),
                    "connectionId", "conn-1",
                    "epoch", 1)));
        }
        awaitUntil("two internal failure results", () -> transport.countOfType("result") == 2);

        assertThat(node.isEstablished()).isTrue();
        assertThat(transport.countOfType("event")).isZero();
        assertThat(transport.sentOfType("result"))
                .allSatisfy(sent -> {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> error =
                            (Map<String, Object>) sent.frame().get("error");
                    assertThat(error).containsEntry("code", "E_INTERNAL");
                });
    }

    @Test
    void afterResultRunsOnceWhenResultSendFails() {
        FakeTransport transport = new FakeTransport();
        AtomicInteger callbacks = new AtomicInteger();
        transport.onSend = sent -> {
            switch (sent.type()) {
                case "hello" -> replyHelloAck(transport, sent, 60_000, 180_000);
                case "result" -> throw new IllegalStateException("write failed");
                default -> {
                }
            }
        };
        node = baseBuilder(transport)
                .commandHandler(request -> CommandReply.success(Map.of("ok", true))
                        .withAfterResult(() -> {
                            callbacks.incrementAndGet();
                            node.publish(StreamEvent.of("after-failed-send", "s1", 1, Map.of()));
                        }))
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "command",
                "commandId", "cmd-1",
                "correlationId", "corr-1",
                "targetAgentId", "agent-1",
                "operation", "op",
                "args", Map.of(),
                "headers", Map.of(),
                "connectionId", "conn-1",
                "epoch", 1)));
        awaitUntil("callback ran after result send failure", () -> callbacks.get() == 1);
        sleep(100);
        assertThat(callbacks.get()).isEqualTo(1);
        assertThat(transport.countOfType("result")).isEqualTo(1);
    }


    @Test
    void preservesRawProtocolFieldsInCatalogCommandSubscribeAndHelloAck() {
        FakeTransport transport = new FakeTransport();
        transport.onSend = sent -> {
            if ("hello".equals(sent.type())) {
                transport.push(transport.connections.get(sent.connectionIndex()), JsonSupport.write(mapOf(
                        "v", 1,
                        "type", "hello.ack",
                        "connectionId", " conn 1 ",
                        "epoch", 1,
                        "heartbeatIntervalMs", 60_000,
                        "heartbeatTimeoutMs", 180_000,
                        "serverTime", "2026-01-01T00:00:00Z",
                        "protocolVersion", "v1")));
            }
        };
        AtomicReference<CatalogRequest> catalogRequest = new AtomicReference<>();
        AtomicReference<NodeCommandRequest> commandRequest = new AtomicReference<>();
        AtomicReference<SubscribeRequest> subscribeRequest = new AtomicReference<>();
        node = baseBuilder(transport)
                .catalogHandler(request -> {
                    catalogRequest.set(request);
                    return List.of(OperationDescriptor.builder("echo")
                            .description("Echo text")
                            .inputSchema(Map.of("type", "object"))
                            .sideEffect("READ")
                            .requiredActions(List.of("echo"))
                            .build());
                })
                .commandHandler(request -> {
                    commandRequest.set(request);
                    return CommandReply.success(Map.of("ok", true));
                })
                .eventReplayHandler((request, sink) -> subscribeRequest.set(request))
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);
        assertThat(node.connectionId()).isEqualTo(" conn 1 ");

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "catalog.request",
                "requestId", " req 1 ",
                "sourceRef", " caller ",
                "connectionId", " conn 1 ",
                "epoch", 1)));
        awaitUntil("catalog handled", () -> catalogRequest.get() != null);
        assertThat(catalogRequest.get().requestId()).isEqualTo(" req 1 ");
        assertThat(catalogRequest.get().sourceRef()).isEqualTo(" caller ");
        awaitUntil("catalog response sent", () -> transport.sentOfType("catalog.response").stream()
                .anyMatch(sent -> " req 1 ".equals(sent.frame().get("requestId"))));

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "command",
                "commandId", " cmd 1 ",
                "correlationId", " corr 1 ",
                "idempotencyKey", " idem 1 ",
                "sourceRef", " source agent ",
                "sourceAgentId", " src agent ",
                "targetAgentId", " target agent ",
                "operation", " echo ",
                "args", Map.of("x", 1),
                "headers", Map.of("h", " v "),
                "connectionId", " conn 1 ",
                "epoch", 1)));
        awaitUntil("command handled", () -> commandRequest.get() != null);
        NodeCommandRequest request = commandRequest.get();
        assertThat(request.commandId()).isEqualTo(" cmd 1 ");
        assertThat(request.correlationId()).isEqualTo(" corr 1 ");
        assertThat(request.idempotencyKey()).isEqualTo(" idem 1 ");
        assertThat(request.sourceRef()).isEqualTo(" source agent ");
        assertThat(request.sourceAgentId()).isEqualTo(" src agent ");
        assertThat(request.targetAgentId()).isEqualTo(" target agent ");
        assertThat(request.operation()).isEqualTo(" echo ");
        awaitUntil("command result sent", () -> transport.sentOfType("result").stream()
                .anyMatch(sent -> " cmd 1 ".equals(sent.frame().get("commandId"))));
        Map<String, Object> result = transport.sentOfType("result").get(0).frame();
        assertThat(result).containsEntry("commandId", " cmd 1 ")
                .containsEntry("correlationId", " corr 1 ");
        Map<String, Object> ack = transport.sentOfType("ack").get(0).frame();
        assertThat(ack).containsEntry("commandId", " cmd 1 ");

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1,
                "type", "subscribe",
                "subscriptionId", " sub 1 ",
                "streamId", " stream 1 ",
                "sinceSeq", 0,
                "connectionId", " conn 1 ",
                "epoch", 1)));
        awaitUntil("subscribe handled", () -> subscribeRequest.get() != null);
        assertThat(subscribeRequest.get().subscriptionId()).isEqualTo(" sub 1 ");
        assertThat(subscribeRequest.get().streamId()).isEqualTo(" stream 1 ");
        assertThat(subscribeRequest.get().connectionId()).isEqualTo(" conn 1 ");
    }

    @Test
    void eventAckRequiresMatchingPendingSequenceAndCurrentConnection() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        node = baseBuilder(transport).build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        node.publish(StreamEvent.of("e1", "s1", 1, Map.of("n", 1)));
        node.publish(StreamEvent.of("e2", "s1", 2, Map.of("n", 2)));
        awaitUntil("two events sent", () -> transport.countOfType("event") == 2);

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "event_ack", "eventId", "e1", "streamId", "s1",
                "connectionId", "conn-1", "epoch", 1)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "event_ack", "eventId", "e1", "streamId", "s1", "sequence", 0,
                "connectionId", "conn-1", "epoch", 1)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "event_ack", "eventId", "e1", "streamId", "s1", "sequence", 2,
                "connectionId", "conn-1", "epoch", 1)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "event_ack", "eventId", "missing", "streamId", "s1", "sequence", 1,
                "connectionId", "conn-1", "epoch", 1)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "event_ack", "eventId", "e1", "streamId", "other", "sequence", 1,
                "connectionId", "conn-1", "epoch", 1)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "event_ack", "eventId", "e1", "streamId", "s1", "sequence", 1,
                "connectionId", "conn-old", "epoch", 99)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "event_ack", "eventId", "e1", "streamId", "s1", "sequence", 1)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "event_ack", "eventId", "e1", "streamId", "s1", "sequence", -1,
                "connectionId", "conn-1", "epoch", 1)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "event_ack", "eventId", "e1", "streamId", "s1", "sequence", "abc",
                "connectionId", "conn-1", "epoch", 1)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "event_ack", "eventId", "e1", "streamId", "s1", "sequence", 1.5,
                "connectionId", "conn-1", "epoch", 1)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "event_ack", "eventId", "e2", "streamId", "s1", "sequence", 2.5,
                "connectionId", "conn-1", "epoch", 1)));

        transport.close(1013, "restart");
        awaitUntil("reconnected", () -> transport.connections.size() == 2
                && node.isEstablished() && node.epoch() == 2L);
        awaitUntil("unacked events resent", () -> transport.countOfType("event") == 4);
        List<String> resent = transport.sentOfType("event").subList(2, 4).stream()
                .map(sent -> String.valueOf(sent.frame().get("eventId"))).toList();
        assertThat(resent).containsExactly("e1", "e2");

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "event_ack", "eventId", "e1", "streamId", "s1", "sequence", 1,
                "connectionId", "conn-2", "epoch", 2)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "event_ack", "eventId", "e1", "streamId", "s1", "sequence", 1,
                "connectionId", "conn-2", "epoch", 2)));
        transport.close(1013, "restart-again");
        awaitUntil("reconnected again", () -> transport.connections.size() == 3
                && node.isEstablished() && node.epoch() == 3L);
        awaitUntil("only e2 resent", () -> transport.countOfType("event") == 5);
        assertThat(transport.sentOfType("event").get(4).frame().get("eventId")).isEqualTo("e2");

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "subscribe", "subscriptionId", "sub-1", "streamId", "s1",
                "sinceSeq", 0, "connectionId", "conn-3", "epoch", 3)));
        awaitUntil("buffer replay after ack", () -> transport.sentOfType("event").stream()
                .skip(5).anyMatch(sent -> "e1".equals(sent.frame().get("eventId"))));
    }

    @Test
    void rejectsBlankRequiredIdentityFieldsAndHandlesEventErrors() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        AtomicInteger catalogCalls = new AtomicInteger();
        List<CatalogRequest> catalogRequests = new java.util.concurrent.CopyOnWriteArrayList<>();
        AtomicInteger commandCalls = new AtomicInteger();
        AtomicInteger replayCalls = new AtomicInteger();
        List<StreamEvent> erroredEvents = new java.util.concurrent.CopyOnWriteArrayList<>();
        AtomicReference<LatticeException> erroredFailure = new AtomicReference<>();
        node = baseBuilder(transport)
                .catalogHandler(request -> {
                    catalogCalls.incrementAndGet();
                    catalogRequests.add(request);
                    return List.of();
                })
                .commandHandler(request -> {
                    commandCalls.incrementAndGet();
                    return CommandReply.success();
                })
                .eventReplayHandler((request, sink) -> replayCalls.incrementAndGet())
                .eventErrorHandler((event, failure) -> {
                    erroredEvents.add(event);
                    erroredFailure.set(failure);
                })
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "catalog.request", "requestId", "   ",
                "sourceRef", " caller ", "connectionId", "conn-1", "epoch", 1)));
        awaitUntil("blank catalog request error", () -> transport.countOfType("error") == 1);
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_VALIDATION");
        assertThat(catalogCalls.get()).isZero();

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "catalog.request", "requestId", "req-empty",
                "sourceRef", "", "connectionId", "conn-1", "epoch", 1)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "catalog.request", "requestId", "req-space",
                "sourceRef", "   ", "connectionId", "conn-1", "epoch", 1)));
        awaitUntil("catalog sourceRef preserved", () -> catalogRequests.size() == 2);
        assertThat(catalogRequests).anySatisfy(request -> {
            assertThat(request.requestId()).isEqualTo("req-empty");
            assertThat(request.sourceRef()).isEmpty();
        });
        assertThat(catalogRequests).anySatisfy(request -> {
            assertThat(request.requestId()).isEqualTo("req-space");
            assertThat(request.sourceRef()).isEqualTo("   ");
        });

        transport.pushLatest(JsonSupport.write(commandFrame("b-op", "   ", Map.of(), "conn-1", 1)));
        awaitUntil("blank operation error", () -> transport.countOfType("error") == 2);
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_VALIDATION")
                .containsEntry("commandId", "b-op");

        transport.pushLatest(JsonSupport.write(commandFrame("   ", "echo", Map.of(), "conn-1", 1)));
        awaitUntil("blank commandId error", () -> transport.countOfType("error") == 3);
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_VALIDATION")
                .doesNotContainKey("commandId");

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "subscribe", "subscriptionId", "sub-blank",
                "streamId", "   ", "sinceSeq", 0, "connectionId", "conn-1", "epoch", 1)));
        awaitUntil("blank subscribe error", () -> transport.countOfType("error") == 4);
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_VALIDATION");
        assertThat(replayCalls.get()).isZero();
        assertThat(commandCalls.get()).isZero();
        assertThat(transport.countOfType("ack")).isZero();
        assertThat(transport.countOfType("result")).isZero();

        node.publish(StreamEvent.of("e1", "s1", 1, Map.of("n", 1)));
        awaitUntil("event sent", () -> transport.countOfType("event") == 1);
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "event_ack", "eventId", "   ", "streamId", "s1", "sequence", 1,
                "connectionId", "conn-1", "epoch", 1)));
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "error", "frameType", "event", "eventId", "e1", "streamId", "s1",
                "code", "E_REJECTED", "message", "rejected", "connectionId", "conn-1", "epoch", 1)));
        awaitUntil("event error handled", () -> erroredEvents.size() == 1);
        assertThat(erroredEvents.get(0).eventId()).isEqualTo("e1");
        assertThat(erroredFailure.get().code()).isEqualTo("E_REJECTED");

        transport.close(1013, "restart");
        awaitUntil("reconnected", () -> transport.connections.size() == 2
                && node.isEstablished() && node.epoch() == 2L);
        sleep(80);
        assertThat(transport.countOfType("event")).isEqualTo(1);
    }

    @Test
    void unsentPendingEventAckIgnoredAndOldGenerationAckRejected() {
        FakeTransport transport = new FakeTransport();
        transport.onSend = sent -> {
            if ("hello".equals(sent.type())) {
                transport.push(transport.connections.get(sent.connectionIndex()), JsonSupport.write(mapOf(
                        "v", 1, "type", "event_ack", "eventId", "e1", "streamId", "s1",
                        "sequence", 1, "connectionId", "conn-1", "epoch", 1)));
                replyHelloAck(transport, sent, 60_000, 180_000);
            }
        };
        node = baseBuilder(transport).build();
        node.publish(StreamEvent.of("e1", "s1", 1, Map.of("n", 1)));
        node.start();
        awaitUntil("node established", node::isEstablished);
        awaitUntil("pending event sent after handshake", () -> transport.countOfType("event") == 1);

        transport.close(1013, "restart");
        awaitUntil("reconnected", () -> transport.connections.size() == 2
                && node.isEstablished() && node.epoch() == 2L);
        awaitUntil("pending event resent", () -> transport.countOfType("event") == 2);
        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "event_ack", "eventId", "e1", "streamId", "s1",
                "sequence", 1, "connectionId", "conn-1", "epoch", 1)));
        transport.close(1013, "restart-again");
        awaitUntil("reconnected again", () -> transport.connections.size() == 3
                && node.isEstablished() && node.epoch() == 3L);
        awaitUntil("event resent after old-generation ack", () -> transport.countOfType("event") == 3);

        transport.pushLatest(JsonSupport.write(mapOf(
                "v", 1, "type", "event_ack", "eventId", "e1", "streamId", "s1",
                "sequence", 1, "connectionId", "conn-3", "epoch", 3)));
        transport.close(1013, "restart-final");
        awaitUntil("reconnected final", () -> transport.connections.size() == 4
                && node.isEstablished() && node.epoch() == 4L);
        sleep(80);
        assertThat(transport.countOfType("event")).isEqualTo(3);
    }

    @Test
    void helloAckBlankOrOversizedConnectionIdReconnects() {
        FakeTransport transport = new FakeTransport();
        transport.onSend = sent -> {
            if ("hello".equals(sent.type())) {
                int number = sent.connectionIndex() + 1;
                String connectionId = switch (number) {
                    case 1 -> "   ";
                    case 2 -> "x".repeat(257);
                    default -> "conn-" + number;
                };
                transport.push(transport.connections.get(sent.connectionIndex()), JsonSupport.write(mapOf(
                        "v", 1,
                        "type", "hello.ack",
                        "connectionId", connectionId,
                        "epoch", number,
                        "heartbeatIntervalMs", 60_000,
                        "heartbeatTimeoutMs", 180_000,
                        "serverTime", "2026-01-01T00:00:00Z",
                        "protocolVersion", "v1")));
            }
        };
        node = baseBuilder(transport).build();
        node.start();
        awaitUntil("reconnected after invalid hello.ack", () -> transport.connections.size() >= 3
                && node.isEstablished() && "conn-3".equals(node.connectionId()));
    }

    @Test
    void resultOnlyAfterResultRunsOnceWhenResultSendFails() {
        FakeTransport transport = new FakeTransport();
        AtomicInteger callbacks = new AtomicInteger();
        transport.onSend = sent -> {
            switch (sent.type()) {
                case "hello" -> replyHelloAck(transport, sent, 60_000, 180_000);
                case "result" -> throw new IllegalStateException("write failed");
                default -> {
                }
            }
        };
        node = baseBuilder(transport)
                .commandHandler(new CommandHandler() {
                    @Override
                    public CommandDecision beforeAck(NodeCommandRequest request) {
                        return CommandDecision.resultOnly(CommandReply.success(Map.of("ok", true))
                                .withAfterResult(callbacks::incrementAndGet));
                    }

                    @Override
                    public CommandReply handle(NodeCommandRequest request) {
                        throw new AssertionError("handle must not be called");
                    }
                })
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        transport.pushLatest(JsonSupport.write(commandFrame("cmd-1", "op", Map.of(), "conn-1", 1)));
        awaitUntil("result-only callback ran after send failure", () -> callbacks.get() == 1);
        sleep(80);
        assertThat(callbacks.get()).isEqualTo(1);
        assertThat(transport.countOfType("result")).isEqualTo(1);
        assertThat(transport.countOfType("ack")).isZero();
    }

    @Test
    void commandPreAckDecisionsControlAckResultAndCallbacks() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        AtomicInteger handleCalls = new AtomicInteger();
        AtomicInteger afterCalls = new AtomicInteger();
        node = baseBuilder(transport)
                .commandHandler(new CommandHandler() {
                    @Override
                    public CommandDecision beforeAck(NodeCommandRequest request) {
                        return switch (request.operation()) {
                            case "ack-only" -> CommandDecision.ackOnly();
                            case "result-only" -> CommandDecision.resultOnly(
                                    CommandReply.success(Map.of("cached", true))
                                            .withAfterResult(afterCalls::incrementAndGet));
                            case "result-fail" -> CommandDecision.resultOnly(
                                    CommandReply.failure("E_CACHED", "cached failure"));
                            case "result-huge" -> CommandDecision.resultOnly(
                                    CommandReply.success(Map.of("blob", "x".repeat(300_000)))
                                            .withAfterResult(afterCalls::incrementAndGet));
                            case "before-throw" -> throw new IllegalStateException("boom");
                            case "before-null" -> {
                                yield null;
                            }
                            default -> CommandDecision.ackAndHandle();
                        };
                    }

                    @Override
                    public CommandReply handle(NodeCommandRequest request) {
                        handleCalls.incrementAndGet();
                        return CommandReply.success(Map.of("echo", request.args().get("x")))
                                .withAfterResult(afterCalls::incrementAndGet);
                    }
                })
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        transport.pushLatest(JsonSupport.write(commandFrame("c1", "ack-only", Map.of(), "conn-1", 1)));
        awaitUntil("ack only sent", () -> transport.countOfType("ack") == 1);
        sleep(80);
        assertThat(transport.countOfType("result")).isZero();
        assertThat(handleCalls.get()).isZero();
        assertThat(afterCalls.get()).isZero();

        transport.pushLatest(JsonSupport.write(commandFrame("c2", "result-only", Map.of(), "conn-1", 1)));
        awaitUntil("result only sent", () -> transport.countOfType("result") == 1);
        assertThat(transport.countOfType("ack")).isEqualTo(1);
        Map<String, Object> cached = resultFrameFor(transport, "c2");
        assertThat(cached).doesNotContainKey("error");
        assertThat(cached.get("result")).isEqualTo(Map.of("cached", true));
        assertThat(handleCalls.get()).isZero();
        assertThat(afterCalls.get()).isEqualTo(1);

        transport.pushLatest(JsonSupport.write(commandFrame("c3", "result-fail", Map.of(), "conn-1", 1)));
        awaitUntil("result failure sent", () -> transport.countOfType("result") == 2);
        assertThat(transport.countOfType("ack")).isEqualTo(1);
        Map<String, Object> failure = resultFrameFor(transport, "c3");
        assertThat(failure.get("error")).isEqualTo(Map.of(
                "code", "E_CACHED", "message", "cached failure", "retryable", false));
        assertThat(handleCalls.get()).isZero();
        assertThat(afterCalls.get()).isEqualTo(1);

        transport.pushLatest(JsonSupport.write(commandFrame("c4", "echo", Map.of("x", "hi"), "conn-1", 1)));
        awaitUntil("normal result sent", () -> transport.countOfType("result") == 3);
        assertThat(transport.countOfType("ack")).isEqualTo(2);
        Map<String, Object> normal = resultFrameFor(transport, "c4");
        assertThat(normal.get("result")).isEqualTo(Map.of("echo", "hi"));
        assertThat(handleCalls.get()).isEqualTo(1);
        assertThat(afterCalls.get()).isEqualTo(2);

        transport.pushLatest(JsonSupport.write(commandFrame("c5", "before-throw", Map.of(), "conn-1", 1)));
        awaitUntil("beforeAck exception result", () -> transport.countOfType("result") == 4);
        Map<String, Object> thrown = resultFrameFor(transport, "c5");
        assertThat(thrown.get("error")).isEqualTo(Map.of(
                "code", "E_INTERNAL", "message", "command handler failed", "retryable", false));
        assertThat(handleCalls.get()).isEqualTo(1);
        assertThat(afterCalls.get()).isEqualTo(2);

        transport.pushLatest(JsonSupport.write(commandFrame("c6", "before-null", Map.of(), "conn-1", 1)));
        awaitUntil("beforeAck null result", () -> transport.countOfType("result") == 5);
        Map<String, Object> nullDecision = resultFrameFor(transport, "c6");
        assertThat(nullDecision.get("error")).isEqualTo(Map.of(
                "code", "E_INTERNAL", "message", "command handler failed", "retryable", false));
        assertThat(handleCalls.get()).isEqualTo(1);
        assertThat(afterCalls.get()).isEqualTo(2);

        transport.pushLatest(JsonSupport.write(commandFrame("c7", "result-huge", Map.of(), "conn-1", 1)));
        awaitUntil("oversized result replacement", () -> transport.countOfType("result") == 6);
        Map<String, Object> huge = resultFrameFor(transport, "c7");
        assertThat(huge.get("error")).isEqualTo(Map.of(
                "code", "E_VALIDATION",
                "message", "command result exceeds max frame size",
                "retryable", false));
        assertThat(afterCalls.get()).isEqualTo(3);
    }

    @Test
    void rejectsMalformedCommandFramesWithErrorAndNoAck() {
        FakeTransport transport = new FakeTransport();
        autoHello(transport, 60_000, 180_000);
        AtomicInteger handleCalls = new AtomicInteger();
        node = baseBuilder(transport)
                .commandHandler(request -> {
                    handleCalls.incrementAndGet();
                    return CommandReply.success(Map.of("ok", true));
                })
                .build();
        node.start();
        awaitUntil("node established", node::isEstablished);

        Map<String, Object> missingConnection = commandFrame("m-conn", "echo", Map.of(), "conn-1", 1);
        missingConnection.remove("connectionId");
        missingConnection.remove("epoch");
        missingConnection.put("correlationId", "corr-m-conn");
        transport.pushLatest(JsonSupport.write(missingConnection));
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_VALIDATION")
                .containsEntry("commandId", "m-conn")
                .containsEntry("correlationId", "corr-m-conn");

        transport.pushLatest(JsonSupport.write(commandFrame("m-stale", "echo", Map.of(), "conn-1", 99)));
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_CONFLICT")
                .containsEntry("commandId", "m-stale");

        Map<String, Object> missingCommandId = commandFrame("m-missing-id", "echo", Map.of(), "conn-1", 1);
        missingCommandId.remove("commandId");
        transport.pushLatest(JsonSupport.write(missingCommandId));
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_VALIDATION")
                .doesNotContainKey("commandId");

        Map<String, Object> missingOperation = commandFrame("m-op", "echo", Map.of(), "conn-1", 1);
        missingOperation.remove("operation");
        transport.pushLatest(JsonSupport.write(missingOperation));
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_VALIDATION")
                .containsEntry("commandId", "m-op");

        Map<String, Object> missingArgs = commandFrame("m-args", "echo", Map.of(), "conn-1", 1);
        missingArgs.remove("args");
        transport.pushLatest(JsonSupport.write(missingArgs));
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_VALIDATION")
                .containsEntry("commandId", "m-args");

        Map<String, Object> badArgs = commandFrame("m-bad-args", "echo", Map.of(), "conn-1", 1);
        badArgs.put("args", List.of("not-object"));
        transport.pushLatest(JsonSupport.write(badArgs));
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_VALIDATION")
                .containsEntry("commandId", "m-bad-args");

        Map<String, Object> badHeaders = commandFrame("m-headers", "echo", Map.of(), "conn-1", 1);
        badHeaders.put("headers", "not-object");
        transport.pushLatest(JsonSupport.write(badHeaders));
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_VALIDATION")
                .containsEntry("commandId", "m-headers");

        Map<String, Object> badDeadline = commandFrame("m-deadline", "echo", Map.of(), "conn-1", 1);
        badDeadline.put("deadlineAt", "not-an-instant");
        transport.pushLatest(JsonSupport.write(badDeadline));
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_VALIDATION")
                .containsEntry("commandId", "m-deadline");

        Map<String, Object> spacedDeadline = commandFrame("m-deadline-space", "echo", Map.of(), "conn-1", 1);
        spacedDeadline.put("deadlineAt", " 2026-01-01T00:00:00Z ");
        transport.pushLatest(JsonSupport.write(spacedDeadline));
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_VALIDATION")
                .containsEntry("commandId", "m-deadline-space");

        Map<String, Object> longCommand = commandFrame("x".repeat(257), "echo", Map.of(), "conn-1", 1);
        longCommand.put("correlationId", "corr-ok");
        transport.pushLatest(JsonSupport.write(longCommand));
        Map<String, Object> longCommandError = transport.sentOfType("error").getLast().frame();
        assertThat(longCommandError)
                .containsEntry("code", "E_VALIDATION")
                .containsEntry("correlationId", "corr-ok")
                .doesNotContainKey("commandId");

        Map<String, Object> longCorrelation = commandFrame("m-corr", "echo", Map.of(), "conn-1", 1);
        longCorrelation.put("correlationId", "c".repeat(257));
        transport.pushLatest(JsonSupport.write(longCorrelation));
        Map<String, Object> longCorrelationError = transport.sentOfType("error").getLast().frame();
        assertThat(longCorrelationError)
                .containsEntry("code", "E_VALIDATION")
                .containsEntry("commandId", "m-corr")
                .doesNotContainKey("correlationId");

        Map<String, Object> blankConnection = commandFrame("m-blank-conn", "echo", Map.of(), "conn-1", 1);
        blankConnection.put("connectionId", "   ");
        transport.pushLatest(JsonSupport.write(blankConnection));
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_VALIDATION")
                .containsEntry("commandId", "m-blank-conn");

        Map<String, Object> nonStringConnection = commandFrame("m-type-conn", "echo", Map.of(), "conn-1", 1);
        nonStringConnection.put("connectionId", 123);
        transport.pushLatest(JsonSupport.write(nonStringConnection));
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_VALIDATION")
                .containsEntry("commandId", "m-type-conn");

        Map<String, Object> stringEpoch = commandFrame("m-string-epoch", "echo", Map.of(), "conn-1", 1);
        stringEpoch.put("epoch", "1");
        transport.pushLatest(JsonSupport.write(stringEpoch));
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_VALIDATION")
                .containsEntry("commandId", "m-string-epoch");

        Map<String, Object> zeroEpoch = commandFrame("m-zero-epoch", "echo", Map.of(), "conn-1", 1);
        zeroEpoch.put("epoch", 0);
        transport.pushLatest(JsonSupport.write(zeroEpoch));
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_VALIDATION")
                .containsEntry("commandId", "m-zero-epoch");

        Map<String, Object> fractionalEpoch = commandFrame("m-frac-epoch", "echo", Map.of(), "conn-1", 1);
        fractionalEpoch.put("epoch", 1.5);
        transport.pushLatest(JsonSupport.write(fractionalEpoch));
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_VALIDATION")
                .containsEntry("commandId", "m-frac-epoch");

        Map<String, Object> nullArgs = commandFrame("m-null-args", "echo", Map.of(), "conn-1", 1);
        nullArgs.put("args", null);
        transport.pushLatest(JsonSupport.write(nullArgs));
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_VALIDATION")
                .containsEntry("commandId", "m-null-args");

        Map<String, Object> nonStringOperation = commandFrame("m-op-type", "echo", Map.of(), "conn-1", 1);
        nonStringOperation.put("operation", 123);
        transport.pushLatest(JsonSupport.write(nonStringOperation));
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_VALIDATION")
                .containsEntry("commandId", "m-op-type");

        Map<String, Object> nonStringCommandId = commandFrame("m-id-type", "echo", Map.of(), "conn-1", 1);
        nonStringCommandId.put("commandId", 123);
        transport.pushLatest(JsonSupport.write(nonStringCommandId));
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_VALIDATION")
                .doesNotContainKey("commandId");

        Map<String, Object> blankLongCorrelation =
                commandFrame("m-blank-corr", "echo", Map.of(), "conn-1", 1);
        blankLongCorrelation.put("correlationId", " ".repeat(257));
        transport.pushLatest(JsonSupport.write(blankLongCorrelation));
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_VALIDATION")
                .containsEntry("commandId", "m-blank-corr")
                .doesNotContainKey("correlationId");

        Map<String, Object> numericDeadline = commandFrame("m-deadline-type", "echo", Map.of(), "conn-1", 1);
        numericDeadline.put("deadlineAt", 123);
        transport.pushLatest(JsonSupport.write(numericDeadline));
        assertThat(transport.sentOfType("error").getLast().frame())
                .containsEntry("code", "E_VALIDATION")
                .containsEntry("commandId", "m-deadline-type");

        assertThat(transport.countOfType("error")).isEqualTo(21);
        assertThat(transport.countOfType("ack")).isZero();
        assertThat(transport.countOfType("result")).isZero();
        assertThat(handleCalls.get()).isZero();
        assertThat(transport.sentOfType("error")).allSatisfy(error -> {
            assertThat(error.frame())
                    .containsEntry("v", 1)
                    .containsEntry("type", "error")
                    .containsEntry("retryable", false)
                    .containsEntry("connectionId", "conn-1")
                    .containsEntry("epoch", 1)
                    .doesNotContainKey("token")
                    .containsKey("message");
            assertThat((String) error.frame().get("message")).isNotBlank();
            assertThat(JsonSupport.write(error.frame())).doesNotContain("token", "secret");
        });

        transport.pushLatest(JsonSupport.write(commandFrame("m-valid", "echo", Map.of(), "conn-1", 1)));
        awaitUntil("valid command processed", () -> transport.countOfType("result") == 1);
        assertThat(transport.countOfType("ack")).isEqualTo(1);
        assertThat(handleCalls.get()).isEqualTo(1);
    }

    private static Map<String, Object> commandFrame(String commandId, String operation,
                                                    Map<String, Object> args,
                                                    String conn, long epoch) {
        return mapOf(
                "v", 1,
                "type", "command",
                "commandId", commandId,
                "correlationId", "corr-" + commandId,
                "targetAgentId", "agent-1",
                "operation", operation,
                "args", args,
                "headers", Map.of(),
                "connectionId", conn,
                "epoch", epoch);
    }

    private static Map<String, Object> resultFrameFor(FakeTransport transport, String commandId) {
        return transport.sentOfType("result").stream()
                .map(FakeTransport.Sent::frame)
                .filter(frame -> commandId.equals(frame.get("commandId")))
                .findFirst()
                .orElseThrow();
    }

    private static LatticeNode.Builder baseBuilder(FakeTransport transport) {
        return LatticeNode.builder()
                .gatewayUrl("ws://127.0.0.1:8080/ws/agent-gateway")
                .credential(CredentialProvider.staticToken("node-secret-token"))
                .profile(AgentProfile.builder("agent-1", "worker").build())
                .transport(transport)
                .reconnect(Duration.ofMillis(20), Duration.ofMillis(80), false)
                .handshakeTimeout(Duration.ofSeconds(2))
                .invokeTimeout(Duration.ofSeconds(2));
    }

    private static void autoHello(FakeTransport transport, long intervalMs, long timeoutMs) {
        transport.onSend = sent -> {
            if ("hello".equals(sent.type())) {
                replyHelloAck(transport, sent, intervalMs, timeoutMs);
            }
        };
    }

    private static void replyHelloAck(FakeTransport transport, FakeTransport.Sent sent,
                                      long intervalMs, long timeoutMs) {
        int number = sent.connectionIndex() + 1;
        transport.push(transport.connections.get(sent.connectionIndex()), JsonSupport.write(mapOf(
                "v", 1,
                "type", "hello.ack",
                "connectionId", "conn-" + number,
                "epoch", number,
                "heartbeatIntervalMs", intervalMs,
                "heartbeatTimeoutMs", timeoutMs,
                "serverTime", "2026-01-01T00:00:00Z",
                "protocolVersion", "v1")));
    }

    private static int indexOfType(List<FakeTransport.Sent> sent, String type, String commandId) {
        for (int i = 0; i < sent.size(); i++) {
            Map<String, Object> frame = sent.get(i).frame();
            if (type.equals(frame.get("type")) && commandId.equals(frame.get("commandId"))) {
                return i;
            }
        }
        return -1;
    }

    private static int indexOfEvent(List<FakeTransport.Sent> sent, String eventId) {
        for (int i = 0; i < sent.size(); i++) {
            Map<String, Object> frame = sent.get(i).frame();
            if ("event".equals(frame.get("type")) && eventId.equals(frame.get("eventId"))) {
                return i;
            }
        }
        return -1;
    }

    private static String sendOutcome(EventReplaySink sink, StreamEvent event) {
        try {
            return sink.send(event) ? "sent" : "cancelled";
        } catch (IllegalArgumentException invalid) {
            return "invalid";
        }
    }

    private static void awaitCancelled(EventReplaySink sink) {
        while (!sink.isCancelled()) {
            try {
                Thread.sleep(5);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(4, TimeUnit.SECONDS)) {
                throw new AssertionError("timed out waiting for latch");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }

    private static Map<String, Object> mapOf(Object... keyValues) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            map.put((String) keyValues[i], keyValues[i + 1]);
        }
        return map;
    }

    private static void awaitUntil(String description, BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            sleep(10);
        }
        throw new AssertionError("timed out waiting for: " + description);
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }

    private static final class UnserializablePayload {
        public String getBoom() {
            throw new IllegalStateException("unserializable payload");
        }
    }
}
