package cn.grandtheory.lattice.sdk.caller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import cn.grandtheory.lattice.sdk.LatticeException;
import cn.grandtheory.lattice.sdk.auth.CredentialProvider;
import cn.grandtheory.lattice.sdk.internal.JsonSupport;
import cn.grandtheory.lattice.sdk.model.AgentDescriptor;
import cn.grandtheory.lattice.sdk.model.AgentEvent;
import cn.grandtheory.lattice.sdk.model.AgentPage;
import cn.grandtheory.lattice.sdk.model.AgentQuery;
import cn.grandtheory.lattice.sdk.model.AgentRelation;
import cn.grandtheory.lattice.sdk.model.CommandOptions;
import cn.grandtheory.lattice.sdk.model.CommandOutcome;
import cn.grandtheory.lattice.sdk.model.EventSnapshot;
import cn.grandtheory.lattice.sdk.model.OperationDescriptor;
import cn.grandtheory.lattice.sdk.model.OperationSummary;
import cn.grandtheory.lattice.sdk.model.RelationStatus;
import cn.grandtheory.lattice.sdk.model.RelationType;
import cn.grandtheory.lattice.sdk.model.TopologyGraph;
import cn.grandtheory.lattice.sdk.model.TopologyQuery;

@Timeout(10)
class LatticeClientTest {

    record Recorded(String method, String path, String rawPath, String rawQuery,
                    String authorization, String xCorrelationId, String lastEventId, String accept,
                    String contentType, String body) {
    }

    @FunctionalInterface
    interface Responder {
        void respond(HttpExchange exchange, Recorded request) throws IOException;
    }

    private HttpServer server;
    private String baseUrl;
    private final List<Recorded> requests = new CopyOnWriteArrayList<>();
    private volatile Responder responder = (exchange, request) -> json(exchange, 404,
            "{\"error\":{\"code\":\"E_NOT_FOUND\",\"message\":\"not found\",\"retryable\":false}}");

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            byte[] bodyBytes = exchange.getRequestBody().readAllBytes();
            Recorded recorded = new Recorded(
                    exchange.getRequestMethod(),
                    exchange.getRequestURI().getPath(),
                    exchange.getRequestURI().getRawPath(),
                    exchange.getRequestURI().getRawQuery(),
                    exchange.getRequestHeaders().getFirst("Authorization"),
                    exchange.getRequestHeaders().getFirst("X-Correlation-Id"),
                    exchange.getRequestHeaders().getFirst("Last-Event-ID"),
                    exchange.getRequestHeaders().getFirst("Accept"),
                    exchange.getRequestHeaders().getFirst("Content-Type"),
                    new String(bodyBytes, StandardCharsets.UTF_8));
            requests.add(recorded);
            try {
                responder.respond(exchange, recorded);
            } catch (Exception failure) {
                try {
                    json(exchange, 500, "{\"error\":{\"code\":\"E_TEST\",\"message\":\""
                            + failure.getClass().getSimpleName() + "\"}}");
                } catch (IOException ignored) {
                    // response may already be committed
                }
            } finally {
                exchange.close();
            }
        });
        server.start();
        baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @AfterEach
    void stopServer() {
        if (server != null) {
            server.stop(0);
        }
    }

    private LatticeClient client() {
        return LatticeClient.builder()
                .baseUrl(baseUrl)
                .callerToken("caller-secret-token")
                .connectTimeout(Duration.ofSeconds(2))
                .requestTimeout(Duration.ofSeconds(3))
                .build();
    }

    @Test
    void discoverSendsFiltersAndParsesPage() {
        responder = (exchange, request) -> json(exchange, 200, """
                {
                  "items": [
                    {
                      "agentId": "a1",
                      "agentType": "worker",
                      "runtimeRef": "runtime-1",
                      "displayName": "Agent One",
                      "description": "worker agent",
                      "instructions": "do work",
                      "protocolVersion": "v1",
                      "catalogVersion": "v1",
                      "capabilitySummary": {"ops": ["echo"]},
                      "listed": true,
                      "health": "ONLINE",
                      "registeredAt": "2026-01-01T00:00:00Z",
                      "updatedAt": "2026-01-01T00:00:01Z",
                      "revokedAt": null,
                      "metadata": {"k": "v"}
                    }
                  ],
                  "nextCursor": "a1"
                }
                """);

        AgentPage page = client().discover(AgentQuery.builder()
                .agentType("worker")
                .capability("echo")
                .health("ONLINE")
                .cursor("c0")
                .limit(10)
                .build());

        assertThat(page.nextCursor()).isEqualTo("a1");
        assertThat(page.items()).hasSize(1);
        AgentDescriptor descriptor = page.items().get(0);
        assertThat(descriptor.agentId()).isEqualTo("a1");
        assertThat(descriptor.agentType()).isEqualTo("worker");
        assertThat(descriptor.runtimeRef()).isEqualTo("runtime-1");
        assertThat(descriptor.displayName()).isEqualTo("Agent One");
        assertThat(descriptor.description()).isEqualTo("worker agent");
        assertThat(descriptor.instructions()).isEqualTo("do work");
        assertThat(descriptor.protocolVersion()).isEqualTo("v1");
        assertThat(descriptor.catalogVersion()).isEqualTo("v1");
        assertThat(descriptor.capabilitySummary()).containsEntry("ops", List.of("echo"));
        assertThat(descriptor.listed()).isTrue();
        assertThat(descriptor.health()).isEqualTo("ONLINE");
        assertThat(descriptor.registeredAt()).isEqualTo(Instant.parse("2026-01-01T00:00:00Z"));
        assertThat(descriptor.updatedAt()).isEqualTo(Instant.parse("2026-01-01T00:00:01Z"));
        assertThat(descriptor.revokedAt()).isNull();
        assertThat(descriptor.metadata()).containsEntry("k", "v");

        Recorded request = requests.get(0);
        assertThat(request.method()).isEqualTo("GET");
        assertThat(request.path()).isEqualTo("/api/v1/agents");
        assertThat(request.rawQuery()).isEqualTo(
                "agentType=worker&capability=echo&health=ONLINE&cursor=c0&limit=10");
        assertThat(request.authorization()).isEqualTo("Bearer caller-secret-token");
        assertThat(request.xCorrelationId()).startsWith("sdk-");
    }

    @Test
    void describeEncodesAgentIdPathSegment() {
        responder = (exchange, request) -> json(exchange, 200, """
                {"agentId":"a 1","agentType":"worker","listed":true,"health":"ONLINE"}
                """);

        AgentDescriptor descriptor = client().describe("a 1");

        assertThat(descriptor.agentId()).isEqualTo("a 1");
        assertThat(requests.get(0).rawPath()).isEqualTo("/api/v1/agents/a%201");
        assertThat(requests.get(0).path()).isEqualTo("/api/v1/agents/a 1");
    }

    @Test
    void helpSupportsSummaryAndSingleOperation() {
        responder = (exchange, request) -> {
            if (request.rawQuery() != null && request.rawQuery().contains("operation=echo")) {
                json(exchange, 200, """
                        {
                          "name": "echo",
                          "version": "v1",
                          "description": "Echo",
                          "inputSchema": {"type": "object"},
                          "outputSchema": {"type": "object"},
                          "sideEffect": "READ",
                          "requiredActions": ["echo"],
                          "idempotent": true,
                          "timeoutMs": 1000,
                          "errors": ["E_VALIDATION"],
                          "examples": ["{}"],
                          "metadata": {"m": "v"}
                        }
                        """);
            } else {
                json(exchange, 200, """
                        [
                          {
                            "name": "echo",
                            "version": "v1",
                            "description": "Echo",
                            "sideEffect": "READ",
                            "requiredActions": ["echo"],
                            "idempotent": true,
                            "metadata": {"m": "v"}
                          }
                        ]
                        """);
            }
        };

        List<OperationSummary> summary = client().help("a1");
        OperationDescriptor descriptor = client().help("a1", "echo");

        assertThat(summary).hasSize(1);
        assertThat(summary.get(0).name()).isEqualTo("echo");
        assertThat(summary.get(0).version()).isEqualTo("v1");
        assertThat(summary.get(0).description()).isEqualTo("Echo");
        assertThat(summary.get(0).sideEffect()).isEqualTo("READ");
        assertThat(summary.get(0).requiredActions()).containsExactly("echo");
        assertThat(summary.get(0).idempotent()).isTrue();
        assertThat(summary.get(0).metadata()).containsEntry("m", "v");

        assertThat(descriptor.name()).isEqualTo("echo");
        assertThat(descriptor.inputSchema()).containsEntry("type", "object");
        assertThat(descriptor.outputSchema()).containsEntry("type", "object");
        assertThat(descriptor.timeoutMs()).isEqualTo(1000L);
        assertThat(descriptor.errors()).containsExactly("E_VALIDATION");
        assertThat(descriptor.examples()).containsExactly("{}");

        assertThat(requests.get(0).path()).isEqualTo("/api/v1/agents/a1/help");
        assertThat(requests.get(1).rawQuery()).isEqualTo("operation=echo");
    }

    @Test
    void relationsRelatedAgentsAndTopology() {
        responder = (exchange, request) -> {
            switch (request.path()) {
                case "/api/v1/agents/a1/relations" -> json(exchange, 200, """
                        [
                          {
                            "relationId": "r1",
                            "relationType": "PEER",
                            "fromAgentId": "a1",
                            "toAgentId": "a2",
                            "status": "ACTIVE",
                            "attributes": {"weight": 1},
                            "createdAt": "2026-01-01T00:00:00Z",
                            "updatedAt": "2026-01-01T00:00:00Z",
                            "revokedAt": null
                          },
                          {
                            "relationId": "r2",
                            "relationType": "PEER",
                            "fromAgentId": "a3",
                            "toAgentId": "a1",
                            "status": "ACTIVE",
                            "attributes": {},
                            "createdAt": "2026-01-01T00:00:00Z",
                            "updatedAt": "2026-01-01T00:00:00Z",
                            "revokedAt": null
                          },
                          {
                            "relationId": "r3",
                            "relationType": "PEER",
                            "fromAgentId": "a4",
                            "toAgentId": "a1",
                            "status": "REVOKED",
                            "createdAt": "2026-01-01T00:00:00Z",
                            "updatedAt": "2026-01-01T00:00:00Z",
                            "revokedAt": "2026-01-02T00:00:00Z"
                          }
                        ]
                        """);
                case "/api/v1/agents/a2" -> json(exchange, 200, """
                        {"agentId":"a2","agentType":"worker","listed":true,"health":"ONLINE"}
                        """);
                case "/api/v1/agents/a3" -> json(exchange, 200, """
                        {"agentId":"a3","agentType":"worker","listed":true,"health":"OFFLINE"}
                        """);
                case "/api/v1/topology" -> json(exchange, 200, """
                        {
                          "generatedAt": "2026-01-01T00:00:00Z",
                          "nodes": [
                            {"agentId":"a1","agentType":"worker","runtimeRef":"runtime-1",
                             "metadata":{},"displayName":"A1","health":"ONLINE","listed":true,
                             "registeredAt":"2026-01-01T00:00:00Z"}
                          ],
                          "edges": [
                            {"edgeId":"r1","edgeType":"PEER","fromAgentId":"a1","toAgentId":"a2",
                             "attributes":{}}
                          ]
                        }
                        """);
                default -> json(exchange, 404,
                        "{\"error\":{\"code\":\"E_NOT_FOUND\",\"message\":\"not found\",\"retryable\":false}}");
            }
        };

        LatticeClient client = client();
        List<AgentRelation> relations = client.relations("a1", RelationType.PEER);
        assertThat(relations).hasSize(3);
        assertThat(relations.get(0).relationId()).isEqualTo("r1");
        assertThat(relations.get(0).relationType()).isEqualTo(RelationType.PEER);
        assertThat(relations.get(0).fromAgentId()).isEqualTo("a1");
        assertThat(relations.get(0).toAgentId()).isEqualTo("a2");
        assertThat(relations.get(0).status()).isEqualTo(RelationStatus.ACTIVE);
        assertThat(relations.get(0).active()).isTrue();
        assertThat(relations.get(0).attributes()).containsEntry("weight", 1);
        assertThat(relations.get(2).active()).isFalse();
        assertThat(requests.get(0).rawQuery()).isEqualTo("relationType=PEER");

        List<AgentDescriptor> peers = client.relatedAgents("a1");
        assertThat(peers).extracting(AgentDescriptor::agentId).containsExactly("a2", "a3");
        assertThat(requests).extracting(Recorded::path).containsExactly(
                "/api/v1/agents/a1/relations",
                "/api/v1/agents/a1/relations",
                "/api/v1/agents/a2",
                "/api/v1/agents/a3");

        TopologyGraph graph = client.topology(TopologyQuery.builder()
                .agentType("worker")
                .health("ONLINE")
                .agentId("a1")
                .build());
        assertThat(graph.generatedAt()).isEqualTo(Instant.parse("2026-01-01T00:00:00Z"));
        assertThat(graph.nodes()).hasSize(1);
        assertThat(graph.nodes().get(0).agentId()).isEqualTo("a1");
        assertThat(graph.nodes().get(0).displayName()).isEqualTo("A1");
        assertThat(graph.edges()).hasSize(1);
        assertThat(graph.edges().get(0).edgeType()).isEqualTo("PEER");
        assertThat(graph.edges().get(0).fromAgentId()).isEqualTo("a1");
        assertThat(graph.edges().get(0).toAgentId()).isEqualTo("a2");
        Recorded topologyRequest = requests.get(requests.size() - 1);
        assertThat(topologyRequest.path()).isEqualTo("/api/v1/topology");
        assertThat(topologyRequest.rawQuery())
                .isEqualTo("agentType=worker&health=ONLINE&agentId=a1");
    }

    @Test
    void invokePostsCommandBodyAndParsesOutcome() {
        responder = (exchange, request) -> json(exchange, 200, """
                {
                  "commandId": "cmd-1",
                  "correlationId": "corr-1",
                  "status": "SUCCEEDED",
                  "duplicate": false,
                  "result": {"echo": "hello"},
                  "errorCode": null,
                  "errorMessage": null,
                  "resultRef": "res-1"
                }
                """);

        CommandOptions options = CommandOptions.builder()
                .idempotencyKey("idem-1")
                .correlationId("corr-1")
                .headers(Map.of("trace", "t-1"))
                .deadlineAt(Instant.parse("2030-01-01T00:00:00Z"))
                .build();
        CommandOutcome outcome = client().invoke("a1", "echo", Map.of("text", "hello"), options);

        assertThat(outcome.succeeded()).isTrue();
        assertThat(outcome.commandId()).isEqualTo("cmd-1");
        assertThat(outcome.correlationId()).isEqualTo("corr-1");
        assertThat(outcome.status()).isEqualTo("SUCCEEDED");
        assertThat(outcome.duplicate()).isFalse();
        assertThat(outcome.result()).containsEntry("echo", "hello");
        assertThat(outcome.resultRef()).isEqualTo("res-1");

        Recorded request = requests.get(0);
        assertThat(request.method()).isEqualTo("POST");
        assertThat(request.path()).isEqualTo("/api/v1/agents/a1/commands");
        assertThat(request.contentType()).isEqualTo("application/json");
        assertThat(request.authorization()).isEqualTo("Bearer caller-secret-token");
        Map<String, Object> body = JsonSupport.parseObject(request.body());
        assertThat(body)
                .containsEntry("operation", "echo")
                .containsEntry("args", Map.of("text", "hello"))
                .containsEntry("headers", Map.of("trace", "t-1"))
                .containsEntry("idempotencyKey", "idem-1")
                .containsEntry("correlationId", "corr-1")
                .containsEntry("deadlineAt", "2030-01-01T00:00:00Z");
    }

    @Test
    void eventsAndSnapshotParseHistoryResponses() {
        responder = (exchange, request) -> {
            if (request.path().endsWith("/events")) {
                json(exchange, 200, """
                        [
                          {
                            "eventId": "e1",
                            "streamId": "s1",
                            "sequence": 6,
                            "commandId": "cmd-1",
                            "correlationId": "corr-1",
                            "payload": {"stage": "done"},
                            "receivedAt": "2026-01-01T00:00:00Z"
                          }
                        ]
                        """);
            } else {
                json(exchange, 200, """
                        {
                          "streamId": "s1",
                          "latestEventSeq": 6,
                          "events": [
                            {
                              "eventId": "e1",
                              "streamId": "s1",
                              "sequence": 6,
                              "payload": {"stage": "done"},
                              "receivedAt": "2026-01-01T00:00:00Z"
                            }
                          ]
                        }
                        """);
            }
        };

        LatticeClient client = client();
        List<AgentEvent> events = client.events("a1", "s1", 5L);
        assertThat(events).hasSize(1);
        assertThat(events.get(0).eventId()).isEqualTo("e1");
        assertThat(events.get(0).streamId()).isEqualTo("s1");
        assertThat(events.get(0).sequence()).isEqualTo(6L);
        assertThat(events.get(0).commandId()).isEqualTo("cmd-1");
        assertThat(events.get(0).correlationId()).isEqualTo("corr-1");
        assertThat(events.get(0).payload()).containsEntry("stage", "done");
        assertThat(events.get(0).receivedAt()).isEqualTo(Instant.parse("2026-01-01T00:00:00Z"));

        EventSnapshot snapshot = client.snapshot("a1", "s1", 5L);
        assertThat(snapshot.streamId()).isEqualTo("s1");
        assertThat(snapshot.latestEventSeq()).isEqualTo(6L);
        assertThat(snapshot.events()).hasSize(1);
        assertThat(snapshot.events().get(0).eventId()).isEqualTo("e1");

        assertThat(requests.get(0).rawQuery()).isEqualTo("streamId=s1&sinceSeq=5");
        assertThat(requests.get(1).path()).isEqualTo("/api/v1/agents/a1/snapshot");
        assertThat(requests.get(1).rawQuery()).isEqualTo("streamId=s1&sinceSeq=5");
    }

    @Test
    void errorEnvelopeIsParsedWithoutLeakingToken() {
        responder = (exchange, request) -> json(exchange, 403, """
                {"error":{"code":"E_FORBIDDEN","message":"forbidden","retryable":false,
                 "correlationId":"corr-9"}}
                """);

        Throwable thrown = catchThrowable(() -> client().describe("a1"));

        assertThat(thrown).isInstanceOf(LatticeException.class);
        LatticeException failure = (LatticeException) thrown;
        assertThat(failure.code()).isEqualTo("E_FORBIDDEN");
        assertThat(failure.httpStatus()).isEqualTo(403);
        assertThat(failure.retryable()).isFalse();
        assertThat(failure.correlationId()).isEqualTo("corr-9");
        assertThat(failure.getMessage()).isEqualTo("forbidden");
        assertThat(failure.getMessage()).doesNotContain("caller-secret-token");
        assertThat(failure.toString()).doesNotContain("caller-secret-token");
    }

    @Test
    void nonEnvelopeHttpErrorsUseStableFallbacks() {
        responder = (exchange, request) -> {
            if (request.path().endsWith("/agents")) {
                plain(exchange, 503, "overloaded");
            } else {
                plain(exchange, 500, "boom");
            }
        };

        LatticeException unavailable = (LatticeException) catchThrowable(() -> client().discover());
        assertThat(unavailable.code()).isEqualTo("E_HTTP_503");
        assertThat(unavailable.httpStatus()).isEqualTo(503);
        assertThat(unavailable.retryable()).isTrue();
        assertThat(unavailable.getMessage()).isEqualTo("HTTP 503");

        LatticeException internal = (LatticeException) catchThrowable(() -> client().describe("a1"));
        assertThat(internal.code()).isEqualTo("E_HTTP_500");
        assertThat(internal.httpStatus()).isEqualTo(500);
        assertThat(internal.retryable()).isFalse();
    }

    @Test
    void credentialProviderFailuresBecomeCredentialErrors() {
        LatticeClient client = LatticeClient.builder()
                .baseUrl(baseUrl)
                .credential(() -> {
                    throw new IllegalStateException("missing LATTICE_TOKEN");
                })
                .build();

        Throwable thrown = catchThrowable(() -> client.discover());

        assertThat(thrown).isInstanceOf(LatticeException.class);
        LatticeException failure = (LatticeException) thrown;
        assertThat(failure.code()).isEqualTo("E_CREDENTIAL");
        assertThat(failure.httpStatus()).isZero();
        assertThat(failure.getMessage()).doesNotContain("LATTICE_TOKEN");
        assertThat(requests).isEmpty();
    }

    @Test
    void malformedListResponsesBecomeProtocolErrors() {
        responder = (exchange, request) -> json(exchange, 200, "{}");

        LatticeException helpFailure = (LatticeException) catchThrowable(() -> client().help("a1"));
        assertThat(helpFailure.code()).isEqualTo("E_PROTOCOL");
        LatticeException relationsFailure =
                (LatticeException) catchThrowable(() -> client().relations("a1"));
        assertThat(relationsFailure.code()).isEqualTo("E_PROTOCOL");
        LatticeException eventsFailure =
                (LatticeException) catchThrowable(() -> client().events("a1", "s1"));
        assertThat(eventsFailure.code()).isEqualTo("E_PROTOCOL");
    }

    @Test
    void builderRequiresHttpsOutsideLoopbackAndRejectsQueryOrFragment() {
        assertThatThrownBy(() -> LatticeClient.builder().baseUrl("http://example.com").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("https");
        assertThatThrownBy(() -> LatticeClient.builder().baseUrl("http://127.example.com").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("https");
        assertThatThrownBy(() -> LatticeClient.builder().baseUrl("https://example.com?token=1").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("query");
        assertThatThrownBy(() -> LatticeClient.builder().baseUrl("https://example.com#frag").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("query");
        assertThatCode(() -> LatticeClient.builder().baseUrl("https://example.com").build())
                .doesNotThrowAnyException();
        assertThatCode(() -> LatticeClient.builder().baseUrl("http://127.0.0.1:8080").build())
                .doesNotThrowAnyException();
        assertThatCode(() -> LatticeClient.builder().baseUrl("http://localhost:8080").build())
                .doesNotThrowAnyException();
    }

    @Test
    void streamEventsDeliversSseEventsAndLastEventId() throws Exception {
        responder = (exchange, request) -> {
            exchange.getResponseHeaders().add("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            OutputStream out = exchange.getResponseBody();
            String first = JsonSupport.write(mapOf(
                    "eventId", "e3",
                    "streamId", "s1",
                    "sequence", 3,
                    "payload", Map.of("n", 1),
                    "receivedAt", "2026-01-01T00:00:03Z"));
            String second = JsonSupport.write(mapOf(
                    "eventId", "e4",
                    "streamId", "s1",
                    "sequence", 4,
                    "payload", Map.of("n", 2),
                    "receivedAt", "2026-01-01T00:00:04Z"));
            out.write(("event:event\nid:3\ndata:" + first + "\n\n").getBytes(StandardCharsets.UTF_8));
            out.write((": keepalive\n\n").getBytes(StandardCharsets.UTF_8));
            out.write(("event:event\nid:4\ndata:" + second + "\n\n").getBytes(StandardCharsets.UTF_8));
            out.flush();
        };

        List<AgentEvent> received = new CopyOnWriteArrayList<>();
        CountDownLatch twoEvents = new CountDownLatch(2);
        EventSubscription subscription = client().streamEvents("a1", "s1", 2L, event -> {
            received.add(event);
            twoEvents.countDown();
        });
        try {
            assertThat(twoEvents.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(subscription.awaitTermination(Duration.ofSeconds(3))).isTrue();
            assertThat(received).hasSize(2);
            assertThat(received.get(0).eventId()).isEqualTo("e3");
            assertThat(received.get(0).sequence()).isEqualTo(3L);
            assertThat(received.get(0).payload()).containsEntry("n", 1);
            assertThat(received.get(1).eventId()).isEqualTo("e4");
            assertThat(received.get(1).sequence()).isEqualTo(4L);
            assertThat(received.get(1).receivedAt())
                    .isEqualTo(Instant.parse("2026-01-01T00:00:04Z"));
            assertThat(subscription.lastEventId()).isEqualTo(Optional.of("4"));
            assertThat(subscription.error()).isEmpty();
            assertThat(subscription.isClosed()).isTrue();
        } finally {
            subscription.close();
        }
        Recorded request = requests.get(0);
        assertThat(request.path()).isEqualTo("/api/v1/agents/a1/streams/s1/events");
        assertThat(request.rawQuery()).isEqualTo("sinceSeq=2");
        assertThat(request.accept()).isEqualTo("text/event-stream");
        assertThat(request.authorization()).isEqualTo("Bearer caller-secret-token");
    }

    @Test
    void streamEventsStaysOpenPastRequestTimeoutOnceHeadersArrive() throws Exception {
        responder = (exchange, request) -> {
            exchange.getResponseHeaders().add("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            OutputStream out = exchange.getResponseBody();
            out.write((": connected\n\n").getBytes(StandardCharsets.UTF_8));
            out.flush();
            try {
                Thread.sleep(800);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
            String event = JsonSupport.write(mapOf(
                    "eventId", "e1",
                    "streamId", "s1",
                    "sequence", 1,
                    "payload", Map.of("n", 1),
                    "receivedAt", "2026-01-01T00:00:01Z"));
            out.write(("event:event\nid:1\ndata:" + event + "\n\n")
                    .getBytes(StandardCharsets.UTF_8));
            out.flush();
        };

        LatticeClient shortTimeout = LatticeClient.builder()
                .baseUrl(baseUrl)
                .callerToken("caller-secret-token")
                .connectTimeout(Duration.ofSeconds(2))
                .requestTimeout(Duration.ofMillis(250))
                .build();
        List<AgentEvent> received = new CopyOnWriteArrayList<>();
        CountDownLatch event = new CountDownLatch(1);
        EventSubscription subscription = shortTimeout.streamEvents("a1", "s1", 0L, item -> {
            received.add(item);
            event.countDown();
        });
        try {
            assertThat(event.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(received).hasSize(1);
            assertThat(received.get(0).eventId()).isEqualTo("e1");
            assertThat(subscription.error()).isEmpty();
        } finally {
            subscription.close();
        }
    }

    @Test
    void streamEventsFromLastEventIdSendsHeaderAndReportsHttpErrors() throws Exception {
        responder = (exchange, request) -> {
            if (request.path().startsWith("/api/v1/agents/bad/")) {
                json(exchange, 404, """
                        {"error":{"code":"E_NOT_FOUND","message":"agent not found","retryable":false}}
                        """);
                return;
            }
            exchange.getResponseHeaders().add("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            exchange.getResponseBody().flush();
        };

        EventSubscription subscription = client().streamEventsFromLastEventId(
                "a1", "s1", "4", event -> { });
        try {
            assertThat(subscription.awaitTermination(Duration.ofSeconds(3))).isTrue();
        } finally {
            subscription.close();
        }
        assertThat(requests.get(0).lastEventId()).isEqualTo("4");
        assertThat(requests.get(0).rawQuery()).isNull();

        Throwable thrown = catchThrowable(() -> client().streamEvents("bad", "s1", 0L, event -> { }));
        assertThat(thrown).isInstanceOf(LatticeException.class);
        LatticeException failure = (LatticeException) thrown;
        assertThat(failure.code()).isEqualTo("E_NOT_FOUND");
        assertThat(failure.httpStatus()).isEqualTo(404);
    }

    private static void json(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    private static void plain(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "text/plain");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    private static Map<String, Object> mapOf(Object... keyValues) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            map.put((String) keyValues[i], keyValues[i + 1]);
        }
        return map;
    }
}
