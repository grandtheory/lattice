package cn.grandtheory.lattice.sdk.caller;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.UUID;

import cn.grandtheory.lattice.sdk.LatticeException;
import cn.grandtheory.lattice.sdk.LatticeProtocol;
import cn.grandtheory.lattice.sdk.auth.CredentialProvider;
import cn.grandtheory.lattice.sdk.internal.JsonSupport;
import cn.grandtheory.lattice.sdk.internal.UriSafety;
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
import cn.grandtheory.lattice.sdk.model.RelationType;
import cn.grandtheory.lattice.sdk.model.TopologyGraph;
import cn.grandtheory.lattice.sdk.model.TopologyQuery;
import tools.jackson.core.type.TypeReference;

/**
 * HTTP caller-side client for Lattice HTTP API v1: discovery, relations/topology,
 * command invocation and events. Credentials are attached only as the Authorization
 * bearer header and are never placed in logs or exception messages.
 */
public final class LatticeClient {

    private static final Duration DEFAULT_CONNECT_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(30);
    private static final TypeReference<List<OperationSummary>> OPERATION_LIST =
            new TypeReference<>() { };
    private static final TypeReference<List<AgentRelation>> RELATION_LIST =
            new TypeReference<>() { };
    private static final TypeReference<List<AgentEvent>> EVENT_LIST =
            new TypeReference<>() { };

    private final URI baseUri;
    private final String baseUrl;
    private final CredentialProvider credential;
    private final Duration requestTimeout;
    private final HttpClient http;

    private LatticeClient(Builder builder) {
        this.baseUri = builder.baseUri;
        this.baseUrl = stripTrailingSlash(builder.baseUri.toString());
        this.credential = builder.credential;
        this.requestTimeout = builder.requestTimeout;
        this.http = HttpClient.newBuilder()
                .connectTimeout(builder.connectTimeout)
                .followRedirects(HttpClient.Redirect.NEVER)
                .version(HttpClient.Version.HTTP_1_1)
                .build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public URI baseUri() {
        return baseUri;
    }

    public AgentPage discover() {
        return discover(AgentQuery.none());
    }

    public AgentPage discover(AgentQuery query) {
        AgentQuery actual = query == null ? AgentQuery.none() : query;
        Map<String, String> params = new LinkedHashMap<>();
        putIfPresent(params, "agentType", actual.agentType());
        putIfPresent(params, "capability", actual.capability());
        putIfPresent(params, "health", actual.health());
        putIfPresent(params, "cursor", actual.cursor());
        if (actual.limit() != null) {
            params.put("limit", String.valueOf(actual.limit()));
        }
        return execute("GET", apiPath("/agents"), params, null, AgentPage.class);
    }

    public AgentDescriptor describe(String agentId) {
        String id = requireAgentId(agentId);
        return execute("GET", apiPath("/agents/" + encodeSegment(id)), Map.of(), null,
                AgentDescriptor.class);
    }

    public List<OperationSummary> help(String agentId) {
        String id = requireAgentId(agentId);
        String json = executeRaw("GET", apiPath("/agents/" + encodeSegment(id) + "/help"),
                Map.of(), null);
        return decodeBody(json, OPERATION_LIST);
    }

    public OperationDescriptor help(String agentId, String operation) {
        String id = requireAgentId(agentId);
        if (operation == null || operation.isBlank()) {
            throw new IllegalArgumentException("operation must not be blank");
        }
        return execute("GET", apiPath("/agents/" + encodeSegment(id) + "/help"),
                Map.of("operation", operation), null, OperationDescriptor.class);
    }

    public List<AgentRelation> relations(String agentId) {
        return relations(agentId, null);
    }

    public List<AgentRelation> relations(String agentId, RelationType type) {
        String id = requireAgentId(agentId);
        Map<String, String> params = new LinkedHashMap<>();
        if (type != null) {
            params.put("relationType", type.name());
        }
        String json = executeRaw("GET", apiPath("/agents/" + encodeSegment(id) + "/relations"),
                params, null);
        return decodeBody(json, RELATION_LIST);
    }

    /**
     * Returns descriptors for the peers connected to this agent by an active PEER
     * relation. Each peer is resolved with {@code GET /api/v1/agents/{id}}.
     */
    public List<AgentDescriptor> relatedAgents(String agentId) {
        String id = requireAgentId(agentId);
        Set<String> peers = new LinkedHashSet<>();
        for (AgentRelation relation : relations(id, RelationType.PEER)) {
            if (relation.status() != cn.grandtheory.lattice.sdk.model.RelationStatus.ACTIVE) {
                continue;
            }
            if (id.equals(relation.fromAgentId())) {
                peers.add(relation.toAgentId());
            } else if (id.equals(relation.toAgentId())) {
                peers.add(relation.fromAgentId());
            }
        }
        List<AgentDescriptor> result = new ArrayList<>();
        for (String peer : peers) {
            result.add(describe(peer));
        }
        return List.copyOf(result);
    }

    public TopologyGraph topology() {
        return topology(TopologyQuery.none());
    }

    public TopologyGraph topology(TopologyQuery query) {
        TopologyQuery actual = query == null ? TopologyQuery.none() : query;
        Map<String, String> params = new LinkedHashMap<>();
        putIfPresent(params, "agentType", actual.agentType());
        putIfPresent(params, "health", actual.health());
        putIfPresent(params, "agentId", actual.agentId());
        return execute("GET", apiPath("/topology"), params, null, TopologyGraph.class);
    }

    public CommandOutcome invoke(String agentId, String operation, Map<String, Object> args) {
        return invoke(agentId, operation, args, CommandOptions.none());
    }

    public CommandOutcome invoke(String agentId, String operation, Map<String, Object> args,
                                 CommandOptions options) {
        String id = requireAgentId(agentId);
        if (operation == null || operation.isBlank()) {
            throw new IllegalArgumentException("operation must not be blank");
        }
        CommandOptions actual = options == null ? CommandOptions.none() : options;
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("operation", operation);
        body.put("args", args == null ? Map.of() : args);
        if (!actual.headers().isEmpty()) {
            body.put("headers", actual.headers());
        }
        putIfPresent(body, "idempotencyKey", actual.idempotencyKey());
        putIfPresent(body, "correlationId", actual.correlationId());
        if (actual.deadlineAt() != null) {
            body.put("deadlineAt", actual.deadlineAt().toString());
        }
        return execute("POST", apiPath("/agents/" + encodeSegment(id) + "/commands"),
                Map.of(), JsonSupport.write(body), CommandOutcome.class);
    }

    public List<AgentEvent> events(String agentId, String streamId) {
        return events(agentId, streamId, 0L);
    }

    public List<AgentEvent> events(String agentId, String streamId, long sinceSeq) {
        String id = requireAgentId(agentId);
        String stream = requireStreamId(streamId);
        if (sinceSeq < 0) {
            throw new IllegalArgumentException("sinceSeq must not be negative");
        }
        Map<String, String> params = new LinkedHashMap<>();
        params.put("streamId", stream);
        params.put("sinceSeq", String.valueOf(sinceSeq));
        String json = executeRaw("GET", apiPath("/agents/" + encodeSegment(id) + "/events"),
                params, null);
        return decodeBody(json, EVENT_LIST);
    }

    public EventSnapshot snapshot(String agentId, String streamId) {
        return snapshot(agentId, streamId, 0L);
    }

    public EventSnapshot snapshot(String agentId, String streamId, long sinceSeq) {
        String id = requireAgentId(agentId);
        String stream = requireStreamId(streamId);
        if (sinceSeq < 0) {
            throw new IllegalArgumentException("sinceSeq must not be negative");
        }
        Map<String, String> params = new LinkedHashMap<>();
        params.put("streamId", stream);
        params.put("sinceSeq", String.valueOf(sinceSeq));
        return execute("GET", apiPath("/agents/" + encodeSegment(id) + "/snapshot"),
                params, null, EventSnapshot.class);
    }

    public EventSubscription streamEvents(String agentId, String streamId, long sinceSeq,
                                          Consumer<AgentEvent> listener) {
        return openEventStream(agentId, streamId, sinceSeq, null, listener);
    }

    public EventSubscription streamEventsFromLastEventId(String agentId, String streamId,
                                                         String lastEventId,
                                                         Consumer<AgentEvent> listener) {
        if (lastEventId == null || lastEventId.isBlank()) {
            throw new IllegalArgumentException("lastEventId must not be blank");
        }
        return openEventStream(agentId, streamId, 0L, lastEventId, listener);
    }

    private EventSubscription openEventStream(String agentId, String streamId, long sinceSeq,
                                              String lastEventId, Consumer<AgentEvent> listener) {
        String id = requireAgentId(agentId);
        String stream = requireStreamId(streamId);
        Objects.requireNonNull(listener, "listener");
        if (sinceSeq < 0) {
            throw new IllegalArgumentException("sinceSeq must not be negative");
        }
        Map<String, String> params = new LinkedHashMap<>();
        if (sinceSeq > 0) {
            params.put("sinceSeq", String.valueOf(sinceSeq));
        }
        URI uri = buildUri(apiPath("/agents/" + encodeSegment(id)
                + "/streams/" + encodeSegment(stream) + "/events"), params);
        HttpRequest.Builder request = HttpRequest.newBuilder(uri)
                .timeout(requestTimeout)
                .header("Accept", "text/event-stream")
                .header("X-Correlation-Id", "sdk-" + UUID.randomUUID())
                .GET();
        applyCredential(request);
        if (lastEventId != null) {
            request.header("Last-Event-ID", lastEventId);
        }
        HttpResponse<InputStream> response;
        try {
            response = http.send(request.build(), HttpResponse.BodyHandlers.ofInputStream());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new LatticeException("E_INTERRUPTED", "event stream open interrupted", interrupted);
        } catch (IOException failure) {
            throw new LatticeException("E_UNAVAILABLE", "event stream open failed: "
                    + failure.getMessage(), true, failure);
        }
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw errorFromResponse(response.statusCode(), readBodyQuietly(response.body()));
        }
        EventSubscription subscription = new EventSubscription(response.body());
        Thread reader = Thread.ofVirtual().name("lattice-sse-" + id + "-" + stream).start(() -> {
            try {
                readSse(response.body(), listener, subscription);
            } finally {
                subscription.markClosed();
            }
        });
        subscription.attachReader(reader);
        return subscription;
    }

    private static void readSse(InputStream body, Consumer<AgentEvent> listener,
                                EventSubscription subscription) {
        String eventName = null;
        String eventId = null;
        StringBuilder data = new StringBuilder();
        boolean hasData = false;
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(body, StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.isEmpty()) {
                    if (hasData) {
                        String payload = data.toString();
                        AgentEvent event = JsonSupport.decode(payload, AgentEvent.class);
                        if (eventId != null) {
                            subscription.recordLastEventId(eventId);
                        }
                        listener.accept(event);
                    }
                    eventName = null;
                    eventId = null;
                    data.setLength(0);
                    hasData = false;
                    continue;
                }
                if (line.startsWith(":")) {
                    continue;
                }
                int colon = line.indexOf(':');
                String field = colon < 0 ? line : line.substring(0, colon);
                String value = colon < 0 ? "" : line.substring(colon + 1);
                if (value.startsWith(" ")) {
                    value = value.substring(1);
                }
                switch (field) {
                    case "event" -> eventName = value;
                    case "id" -> eventId = value;
                    case "data" -> {
                        if (hasData) {
                            data.append('\n');
                        }
                        data.append(value);
                        hasData = true;
                    }
                    default -> {
                        // Unknown SSE fields are ignored (heartbeats, retry, etc.).
                    }
                }
            }
        } catch (IOException ignored) {
            // Closing the subscription interrupts the reader and ends the stream.
        } catch (RuntimeException failure) {
            if (failure instanceof LatticeException lattice) {
                subscription.recordError(lattice);
            } else {
                subscription.recordError(new LatticeException("E_PROTOCOL",
                        "failed to process event stream", failure));
            }
        }
    }

    private static <T> T decodeBody(String json, TypeReference<T> type) {
        try {
            return JsonSupport.decode(json, type);
        } catch (IllegalArgumentException invalid) {
            throw new LatticeException("E_PROTOCOL", "unexpected response body: "
                    + invalid.getMessage(), invalid);
        }
    }

    private <T> T execute(String method, String path, Map<String, String> params, String jsonBody,
                          Class<T> type) {
        String json = executeRaw(method, path, params, jsonBody);
        try {
            return JsonSupport.decode(json, type);
        } catch (IllegalArgumentException invalid) {
            throw new LatticeException("E_PROTOCOL", "unexpected response body: "
                    + invalid.getMessage(), invalid);
        }
    }

    private String executeRaw(String method, String path, Map<String, String> params,
                              String jsonBody) {
        URI uri = buildUri(path, params);
        HttpRequest.Builder request = HttpRequest.newBuilder(uri)
                .timeout(requestTimeout)
                .header("Accept", "application/json")
                .header("X-Correlation-Id", "sdk-" + UUID.randomUUID());
        applyCredential(request);
        if ("POST".equals(method)) {
            request.header("Content-Type", "application/json");
            request.POST(HttpRequest.BodyPublishers.ofString(
                    jsonBody == null ? "{}" : jsonBody, StandardCharsets.UTF_8));
        } else {
            request.method(method, HttpRequest.BodyPublishers.noBody());
        }
        HttpResponse<String> response;
        try {
            response = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new LatticeException("E_INTERRUPTED", "request interrupted", interrupted);
        } catch (IOException failure) {
            throw new LatticeException("E_UNAVAILABLE", "request failed: "
                    + failure.getClass().getSimpleName(), true, failure);
        }
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw errorFromResponse(response.statusCode(), response.body());
        }
        return response.body() == null ? "" : response.body();
    }

    private void applyCredential(HttpRequest.Builder request) {
        if (credential == null) {
            return;
        }
        String token;
        try {
            token = credential.token();
        } catch (RuntimeException failure) {
            throw new LatticeException("E_CREDENTIAL", "credential provider failed", failure);
        }
        if (token == null || token.isBlank()) {
            throw new LatticeException("E_CREDENTIAL", "credential token is empty", false);
        }
        request.header("Authorization", "Bearer " + token);
    }

    private static LatticeException errorFromResponse(int status, String body) {
        String code = "E_HTTP_" + status;
        String message = "HTTP " + status;
        boolean retryable = status == 503 || status == 504 || status == 429;
        String correlationId = null;
        if (body != null && !body.isBlank()) {
            try {
                Map<String, Object> parsed = JsonSupport.parseObject(body);
                Object errorNode = parsed.get("error");
                if (errorNode instanceof Map<?, ?> error) {
                    Object rawCode = error.get("code");
                    if (rawCode instanceof String text && !text.isBlank()) {
                        code = text;
                    }
                    Object rawMessage = error.get("message");
                    if (rawMessage instanceof String text && !text.isBlank()) {
                        message = text;
                    }
                    Object rawRetryable = error.get("retryable");
                    if (rawRetryable instanceof Boolean flag) {
                        retryable = flag;
                    }
                    Object rawCorrelation = error.get("correlationId");
                    if (rawCorrelation instanceof String text && !text.isBlank()) {
                        correlationId = text;
                    }
                }
            } catch (RuntimeException ignored) {
                // Keep stable fallback error details when response is not the standard envelope.
            }
        }
        return new LatticeException(code, message, retryable, status, correlationId, null);
    }

    private static String readBodyQuietly(InputStream body) {
        try (InputStream input = body) {
            return new String(input.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException ignored) {
            return "";
        }
    }

    private static URI buildUri(String path, Map<String, String> params) {
        StringBuilder builder = new StringBuilder(path);
        boolean first = true;
        for (Map.Entry<String, String> entry : params.entrySet()) {
            if (entry.getValue() == null) {
                continue;
            }
            builder.append(first ? '?' : '&');
            first = false;
            builder.append(encodeQuery(entry.getKey())).append('=')
                    .append(encodeQuery(entry.getValue()));
        }
        return URI.create(builder.toString());
    }

    private String apiPath(String suffix) {
        return baseUrl + LatticeProtocol.HTTP_API_PREFIX + suffix;
    }

    private static String stripTrailingSlash(String value) {
        String result = value;
        while (result.endsWith("/")) {
            result = result.substring(0, result.length() - 1);
        }
        return result;
    }

    private static String encodeSegment(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static String encodeQuery(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static String requireAgentId(String agentId) {
        if (agentId == null || agentId.isBlank()) {
            throw new IllegalArgumentException("agentId must not be blank");
        }
        return agentId.trim();
    }

    private static String requireStreamId(String streamId) {
        if (streamId == null || streamId.isBlank()) {
            throw new IllegalArgumentException("streamId must not be blank");
        }
        return streamId.trim();
    }

    private static void putIfPresent(Map<String, String> map, String key, String value) {
        if (value != null) {
            map.put(key, value);
        }
    }

    private static void putIfPresent(Map<String, Object> map, String key, Object value) {
        if (value != null) {
            map.put(key, value);
        }
    }

    public static final class Builder {
        private URI baseUri;
        private CredentialProvider credential;
        private Duration connectTimeout = DEFAULT_CONNECT_TIMEOUT;
        private Duration requestTimeout = DEFAULT_REQUEST_TIMEOUT;

        private Builder() {
        }

        public Builder baseUrl(String baseUrl) {
            if (baseUrl == null || baseUrl.isBlank()) {
                throw new IllegalArgumentException("baseUrl must not be blank");
            }
            return baseUrl(URI.create(baseUrl.trim()));
        }

        public Builder baseUrl(URI baseUri) {
            Objects.requireNonNull(baseUri, "baseUri");
            String scheme = baseUri.getScheme() == null ? "" : baseUri.getScheme().toLowerCase();
            if (!"http".equals(scheme) && !"https".equals(scheme)) {
                throw new IllegalArgumentException("baseUrl must use http or https");
            }
            if (baseUri.getHost() == null || baseUri.getHost().isBlank()) {
                throw new IllegalArgumentException("baseUrl must include a host");
            }
            if (baseUri.getRawUserInfo() != null) {
                throw new IllegalArgumentException("baseUrl must not contain user info");
            }
            if (baseUri.getRawQuery() != null || baseUri.getRawFragment() != null) {
                throw new IllegalArgumentException("baseUrl must not contain query or fragment");
            }
            if ("http".equals(scheme) && !UriSafety.isLoopbackHost(baseUri.getHost())) {
                throw new IllegalArgumentException("non-loopback baseUrl must use https://");
            }
            this.baseUri = baseUri;
            return this;
        }

        public Builder credential(CredentialProvider credential) {
            this.credential = credential;
            return this;
        }

        public Builder callerToken(String callerToken) {
            this.credential = CredentialProvider.staticToken(callerToken);
            return this;
        }

        public Builder connectTimeout(Duration connectTimeout) {
            if (connectTimeout == null || connectTimeout.isNegative() || connectTimeout.isZero()) {
                throw new IllegalArgumentException("connectTimeout must be positive");
            }
            this.connectTimeout = connectTimeout;
            return this;
        }

        public Builder requestTimeout(Duration requestTimeout) {
            if (requestTimeout == null || requestTimeout.isNegative() || requestTimeout.isZero()) {
                throw new IllegalArgumentException("requestTimeout must be positive");
            }
            this.requestTimeout = requestTimeout;
            return this;
        }

        public LatticeClient build() {
            if (baseUri == null) {
                throw new IllegalStateException("baseUrl is required");
            }
            return new LatticeClient(this);
        }
    }
}
