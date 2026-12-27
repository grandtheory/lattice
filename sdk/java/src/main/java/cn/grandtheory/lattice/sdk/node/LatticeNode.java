package cn.grandtheory.lattice.sdk.node;

import java.math.BigDecimal;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import cn.grandtheory.lattice.sdk.LatticeException;
import cn.grandtheory.lattice.sdk.LatticeProtocol;
import cn.grandtheory.lattice.sdk.auth.CredentialProvider;
import cn.grandtheory.lattice.sdk.internal.JsonSupport;
import cn.grandtheory.lattice.sdk.internal.UriSafety;
import cn.grandtheory.lattice.sdk.model.AgentProfile;
import cn.grandtheory.lattice.sdk.model.CommandOptions;
import cn.grandtheory.lattice.sdk.model.CommandOutcome;
import cn.grandtheory.lattice.sdk.model.OperationDescriptor;
import cn.grandtheory.lattice.sdk.validation.LatticeValidator;
import cn.grandtheory.lattice.sdk.validation.ValidationMode;
import tools.jackson.core.JacksonException;
import tools.jackson.core.type.TypeReference;

/**
 * Node-side client: connects outbound to the Lattice Gateway, completes hello and
 * heartbeat, handles catalog/command/subscribe frames and publishes stream events.
 * A node can also invoke other agents through {@code command.request} frames.
 */
public final class LatticeNode implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(LatticeNode.class);
    private static final Duration DEFAULT_BASE_RECONNECT = Duration.ofSeconds(1);
    private static final Duration DEFAULT_MAX_RECONNECT = Duration.ofSeconds(30);
    private static final Duration DEFAULT_HANDSHAKE_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration DEFAULT_INVOKE_TIMEOUT = Duration.ofSeconds(60);
    private static final int DEFAULT_MAX_BUFFERED_EVENTS = 10_000;
    private static final int SERVER_EVENT_DEDUP_WINDOW = 10_000;
    private static final int RELAY_HEADROOM_BYTES = 1024;
    private static final long ORPHAN_RESULT_TTL_NANOS = TimeUnit.MINUTES.toNanos(1);
    private static final int MAX_ORPHAN_RESULTS = 256;
    private static final long MAX_ORPHAN_RESULT_BYTES = 4L * 1024 * 1024;
    private static final Set<Integer> FATAL_CLOSE_CODES = Set.of(4400, 4401, 4403, 4409);
    private static final TypeReference<Map<String, Object>> MAP_TYPE =
            new TypeReference<>() { };

    private final URI gatewayUrl;
    private final CredentialProvider credential;
    private final AgentProfile profile;
    private final CatalogHandler catalogHandler;
    private final CommandHandler commandHandler;
    private final WebSocketTransport transport;
    private final Duration baseReconnectDelay;
    private final Duration maxReconnectDelay;
    private final Duration handshakeTimeout;
    private final Duration invokeTimeout;
    private final boolean jitter;
    private final int maxBufferedEvents;
    private final ValidationMode validationMode;
    private final EventErrorHandler eventErrorHandler;
    private final EventReplayHandler eventReplayHandler;
    private final ScheduledExecutorService scheduler;
    private final ExecutorService workers;

    private final Object stateLock = new Object();
    private final Object writeLock = new Object();
    private final Object eventLock = new Object();
    private final Object replayLock = new Object();
    private final AtomicLong frameSequence = new AtomicLong();

    private volatile NodeState state = NodeState.DISCONNECTED;
    private volatile long generation;
    private volatile String connectionId;
    private volatile long epoch;
    private volatile long heartbeatIntervalMs = 15_000L;
    private volatile long heartbeatTimeoutMs = 45_000L;
    private volatile long lastHeartbeatAckNanos;
    private volatile boolean closing;
    private volatile boolean fatal;
    private int reconnectAttempt;
    private ScheduledFuture<?> reconnectTask;
    private ScheduledFuture<?> handshakeTask;
    private ScheduledFuture<?> heartbeatTask;

    private final Map<String, Deque<StreamEvent>> streamBuffers = new HashMap<>();
    private final Map<String, Set<String>> streamEventIds = new HashMap<>();
    private final LinkedHashMap<PendingEventKey, PendingEvent> pendingEvents = new LinkedHashMap<>();
    private final Map<String, String> subscriptions = new ConcurrentHashMap<>();
    private final Map<String, ReplayContext> activeReplays = new HashMap<>();

    private final Map<String, PendingInvoke> invokesByCorrelation = new ConcurrentHashMap<>();
    private final Map<String, Set<String>> correlationsByCommand = new ConcurrentHashMap<>();
    private final LinkedHashMap<String, CachedResult> orphanResults = new LinkedHashMap<>();

    private LatticeNode(Builder builder) {
        this.gatewayUrl = builder.gatewayUrl;
        this.credential = builder.credential;
        this.profile = builder.profile;
        this.catalogHandler = builder.catalogHandler == null
                ? CatalogHandler.empty() : builder.catalogHandler;
        this.commandHandler = builder.commandHandler;
        this.transport = builder.transport == null
                ? new JdkWebSocketTransport() : builder.transport;
        this.baseReconnectDelay = builder.baseReconnectDelay;
        this.maxReconnectDelay = builder.maxReconnectDelay;
        this.handshakeTimeout = builder.handshakeTimeout;
        this.invokeTimeout = builder.invokeTimeout;
        this.jitter = builder.jitter;
        this.maxBufferedEvents = builder.maxBufferedEvents;
        this.validationMode = builder.validationMode;
        this.eventErrorHandler = builder.eventErrorHandler;
        this.eventReplayHandler = builder.eventReplayHandler;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "lattice-node-" + profile.agentId());
            thread.setDaemon(true);
            return thread;
        });
        this.workers = Executors.newVirtualThreadPerTaskExecutor();
    }

    public static Builder builder() {
        return new Builder();
    }

    public AgentProfile profile() {
        return profile;
    }

    public NodeState state() {
        return state;
    }

    public boolean isEstablished() {
        return state == NodeState.ESTABLISHED && connectionId != null && !closing;
    }

    public String connectionId() {
        return connectionId;
    }

    public Long epoch() {
        return connectionId == null ? null : epoch;
    }

    public URI gatewayUrl() {
        return gatewayUrl;
    }

    /** Starts the outbound connection; safe to call more than once. */
    public void start() {
        synchronized (stateLock) {
            if (closing || fatal || state != NodeState.DISCONNECTED) {
                return;
            }
            cancelReconnectLocked();
            reconnectAttempt = 0;
        }
        connectInternal();
    }

    @Override
    public void close() {
        long gen;
        synchronized (stateLock) {
            if (closing) {
                return;
            }
            closing = true;
            gen = ++generation;
            cancelTasksLocked();
            state = NodeState.STOPPED;
            connectionId = null;
            epoch = 0;
        }
        cancelAllReplays();
        failAllInvokes(new LatticeException("E_UNAVAILABLE", "node closed", true, 0, null, null));
        try {
            transport.close(1000, "CLIENT_CLOSE");
        } catch (RuntimeException ignored) {
            // closing anyway
        }
        scheduler.shutdownNow();
        workers.shutdownNow();
        log.info("lattice node closed agentId={} generation={}", profile.agentId(), gen);
    }

    /** Publishes an event to the Gateway and keeps it for subscribe replay until acked. */
    public void publish(StreamEvent event) {
        Objects.requireNonNull(event, "event");
        validateEventFrame(event);
        synchronized (eventLock) {
            Deque<StreamEvent> buffer = streamBuffers.computeIfAbsent(
                    event.streamId(), key -> new ArrayDeque<>());
            Set<String> seenIds = streamEventIds.computeIfAbsent(
                    event.streamId(), key -> new LinkedHashSet<>());
            PendingEventKey pendingKey = new PendingEventKey(event.streamId(), event.eventId());
            if (!buffer.isEmpty() && event.sequence() <= buffer.peekLast().sequence()) {
                throw new IllegalArgumentException(
                        "event sequence must increase for stream " + event.streamId());
            }
            if (pendingEvents.containsKey(pendingKey) || seenIds.contains(event.eventId())) {
                throw new IllegalArgumentException("duplicate eventId: " + event.eventId());
            }
            buffer.addLast(event);
            seenIds.add(event.eventId());
            while (buffer.size() > maxBufferedEvents) {
                StreamEvent evicted = buffer.pollFirst();
                if (evicted != null) {
                    pendingEvents.remove(new PendingEventKey(evicted.streamId(), evicted.eventId()));
                }
            }
            int dedupWindow = Math.max(SERVER_EVENT_DEDUP_WINDOW, maxBufferedEvents);
            while (seenIds.size() > dedupWindow) {
                java.util.Iterator<String> iterator = seenIds.iterator();
                iterator.next();
                iterator.remove();
            }
            pendingEvents.put(pendingKey, new PendingEvent(event));
            if (isEstablished()) {
                sendEventFrame(generation, event);
            }
        }
    }

    /**
     * Invokes another agent by sending {@code command.request} over the current WSS
     * connection. The returned future completes when {@code command.result} arrives
     * or fails on rejection/timeout/disconnect.
     */
    public CompletableFuture<CommandOutcome> invoke(String targetAgentId, String operation,
                                                    Map<String, Object> args,
                                                    CommandOptions options) {
        if (targetAgentId == null || targetAgentId.isBlank()) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("targetAgentId must not be blank"));
        }
        if (operation == null || operation.isBlank()) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("operation must not be blank"));
        }
        String target = targetAgentId.trim();
        String trimmedOperation = operation.trim();
        CommandOptions actual = options == null ? CommandOptions.none() : options;
        String correlationId = actual.correlationId() == null
                ? "sdk-" + UUID.randomUUID() : actual.correlationId();
        Map<String, Object> preflight = commandRequestFrame("x".repeat(64), Long.MAX_VALUE,
                correlationId, target, trimmedOperation, args, actual);
        try {
            ensureFrameFits(preflight, "command.request frame", RELAY_HEADROOM_BYTES);
        } catch (IllegalArgumentException invalid) {
            return CompletableFuture.failedFuture(invalid);
        }
        if (invokesByCorrelation.containsKey(correlationId)) {
            return CompletableFuture.failedFuture(new IllegalArgumentException(
                    "correlationId is already in flight: " + correlationId));
        }
        String conn;
        long ep;
        long gen;
        synchronized (stateLock) {
            if (state != NodeState.ESTABLISHED || connectionId == null || closing) {
                return CompletableFuture.failedFuture(new LatticeException(
                        "E_UNAVAILABLE", "node is not connected", true, 0, null, null));
            }
            conn = connectionId;
            ep = epoch;
            gen = generation;
        }
        Map<String, Object> frame = commandRequestFrame(conn, ep, correlationId,
                target, trimmedOperation, args, actual);
        try {
            ensureFrameFits(frame, "command.request frame", RELAY_HEADROOM_BYTES);
        } catch (IllegalArgumentException invalid) {
            return CompletableFuture.failedFuture(invalid);
        }
        CompletableFuture<CommandOutcome> future = new CompletableFuture<>();
        PendingInvoke pending = new PendingInvoke(correlationId, target, trimmedOperation, actual.idempotencyKey(), future);
        PendingInvoke previous = invokesByCorrelation.putIfAbsent(correlationId, pending);
        if (previous != null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException(
                    "correlationId is already in flight: " + correlationId));
        }
        Duration timeout = invokeTimeout;
        if (actual.deadlineAt() != null) {
            Duration untilDeadline = Duration.between(Instant.now(), actual.deadlineAt());
            if (!untilDeadline.isNegative() && untilDeadline.compareTo(timeout) < 0) {
                timeout = untilDeadline.plusSeconds(1);
            }
        }
        if (!timeout.isZero() && !timeout.isNegative()) {
            ScheduledFuture<?> timeoutTask = scheduler.schedule(
                    () -> pendingTimeout(correlationId), timeout.toMillis(), TimeUnit.MILLISECONDS);
            pending.timeoutTask = timeoutTask;
        }
        if (!sendSessionFrame(gen, conn, ep, frame)) {
            removePendingInvoke(correlationId);
            if (!future.isDone()) {
                future.completeExceptionally(new LatticeException(
                        "E_UNAVAILABLE", "command.request could not be sent", true, 0, null, null));
            }
        }
        return future;
    }

    private static Map<String, Object> commandRequestFrame(String conn, long ep,
                                                           String correlationId,
                                                           String target, String operation,
                                                           Map<String, Object> args,
                                                           CommandOptions options) {
        Map<String, Object> frame = new LinkedHashMap<>();
        frame.put("v", LatticeProtocol.FRAME_VERSION);
        frame.put("type", "command.request");
        frame.put("connectionId", conn);
        frame.put("epoch", ep);
        frame.put("correlationId", correlationId);
        frame.put("targetAgentId", target);
        frame.put("operation", operation);
        frame.put("args", args == null ? Map.of() : args);
        if (!options.headers().isEmpty()) {
            frame.put("headers", options.headers());
        }
        putIfPresent(frame, "idempotencyKey", options.idempotencyKey());
        if (options.deadlineAt() != null) {
            frame.put("deadlineAt", options.deadlineAt().toString());
        }
        return frame;
    }

    public CompletableFuture<CommandOutcome> invoke(String targetAgentId, String operation,
                                                    Map<String, Object> args) {
        return invoke(targetAgentId, operation, args, CommandOptions.none());
    }

    // ---------------------------------------------------------------- lifecycle

    private void connectInternal() {
        long gen;
        synchronized (stateLock) {
            if (closing || fatal || state != NodeState.DISCONNECTED) {
                return;
            }
            cancelReconnectLocked();
            state = NodeState.CONNECTING;
            gen = ++generation;
        }
        String token;
        try {
            token = credential.token();
        } catch (RuntimeException failure) {
            failConnection(gen, 1011, "CREDENTIAL_ERROR");
            return;
        }
        if (token == null || token.isBlank()) {
            failConnection(gen, 1011, "CREDENTIAL_ERROR");
            return;
        }
        synchronized (stateLock) {
            if (gen != generation || closing || fatal || state != NodeState.CONNECTING) {
                return;
            }
        }
        try {
            transport.connect(gatewayUrl, token, new Listener(gen));
        } catch (RuntimeException failure) {
            failConnection(gen, 1011, "CONNECT_FAILED");
        }
    }

    private void handleOpen(long gen) {
        boolean stale;
        synchronized (stateLock) {
            stale = gen != generation || closing || state != NodeState.CONNECTING;
            if (!stale) {
                state = NodeState.HANDSHAKE;
                cancelHandshakeLocked();
                handshakeTask = scheduler.schedule(
                        () -> failConnection(gen, 1011, "HANDSHAKE_TIMEOUT"),
                        Math.max(1L, handshakeTimeout.toMillis()), TimeUnit.MILLISECONDS);
            }
        }
        if (stale) {
            try {
                transport.close(1000, "STALE");
            } catch (RuntimeException ignored) {
                // closing a superseded connection is best effort
            }
            return;
        }
        if (!sendHello(gen)) {
            failConnection(gen, 1011, "HELLO_SEND_FAILED");
        }
    }

    static Map<String, Object> helloFrame(AgentProfile profile) {
        Map<String, Object> hello = new LinkedHashMap<>();
        hello.put("v", LatticeProtocol.FRAME_VERSION);
        hello.put("type", "hello");
        hello.put("agentId", profile.agentId());
        putIfPresent(hello, "agentType", profile.agentType());
        putIfPresent(hello, "runtimeRef", profile.runtimeRef());
        putIfPresent(hello, "displayName", profile.displayName());
        putIfPresent(hello, "description", profile.description());
        putIfPresent(hello, "instructions", profile.instructions());
        hello.put("protocolVersion", profile.protocolVersion());
        hello.put("catalogVersion", profile.catalogVersion());
        if (profile.hasCapabilitySummary()) {
            // Send both the canonical name and the legacy v42 alias for interoperability.
            hello.put("capabilitySummary", profile.capabilitySummary());
            hello.put("capabilities", profile.capabilitySummary());
        }
        if (profile.hasMetadata()) {
            hello.put("metadata", profile.metadata());
        }
        return hello;
    }

    static void validateHelloFrame(AgentProfile profile) {
        String json;
        try {
            json = JsonSupport.write(helloFrame(profile));
        } catch (RuntimeException failure) {
            throw new IllegalArgumentException(
                    "AgentProfile cannot be serialized into a hello frame", failure);
        }
        if (json.getBytes(StandardCharsets.UTF_8).length > LatticeProtocol.MAX_FRAME_BYTES) {
            throw new IllegalArgumentException(
                    "hello frame exceeds " + LatticeProtocol.MAX_FRAME_BYTES + " bytes; reduce metadata or capabilitySummary");
        }
    }

    private boolean sendHello(long gen) {
        String json = encodeFrame(helloFrame(profile));
        if (json == null) {
            return false;
        }
        synchronized (writeLock) {
            if (gen != generation || state != NodeState.HANDSHAKE || closing) {
                return false;
            }
            try {
                transport.sendText(json);
                return true;
            } catch (RuntimeException failure) {
                return false;
            }
        }
    }

    private void handleText(long gen, String message) {
        if (gen != generation || closing) {
            return;
        }
        if (message == null || message.getBytes(StandardCharsets.UTF_8).length
                > LatticeProtocol.MAX_FRAME_BYTES) {
            failConnection(gen, 1011, "FRAME_TOO_LARGE");
            return;
        }
        Map<String, Object> frame;
        try {
            frame = JsonSupport.parseObject(message);
        } catch (RuntimeException invalid) {
            log.warn("invalid gateway frame json agentId={}", profile.agentId());
            return;
        }
        String type = text(frame, "type");
        if (type == null) {
            return;
        }
        NodeState current = state;
        if (current == NodeState.HANDSHAKE) {
            if ("hello.ack".equals(type)) {
                handleHelloAck(gen, frame);
            } else if ("error".equals(type)) {
                String code = text(frame, "code");
                log.warn("gateway hello error agentId={} code={} message={}",
                        profile.agentId(), code, frame.get("message"));
                if ("E_UNAUTHORIZED".equals(code) || "E_NOT_FOUND".equals(code)) {
                    markFatal(gen, 4401, "UNAUTHORIZED");
                } else if ("E_UNSUPPORTED".equals(code)) {
                    markFatal(gen, 4400, "UNSUPPORTED_PROTOCOL");
                } else {
                    failConnection(gen, 1011, "HELLO_ERROR");
                }
            }
            return;
        }
        if (current != NodeState.ESTABLISHED) {
            return;
        }
        switch (type) {
            case "heartbeat.ack" -> {
                if (matchesCurrent(frame)) {
                    lastHeartbeatAckNanos = System.nanoTime();
                }
            }
            case "error" -> handleErrorFrame(frame);
            case "catalog.request" -> handleCatalogRequest(gen, frame);
            case "command" -> handleCommandFrame(gen, frame);
            case "subscribe" -> handleSubscribe(gen, frame);
            case "unsubscribe" -> handleUnsubscribe(gen, frame);
            case "event_ack" -> handleEventAck(gen, frame);
            case "command.accepted" -> handleCommandAccepted(gen, frame);
            case "command.result" -> handleCommandResult(gen, frame);
            default -> log.debug("ignoring gateway frame type={}", type);
        }
    }

    private void handleHelloAck(long gen, Map<String, Object> frame) {
        String ackConnectionId = rawRequiredText(frame, "connectionId");
        Long ackEpoch = longValue(frame, "epoch");
        if (ackConnectionId == null || ackConnectionId.length() > 256
                || ackEpoch == null || ackEpoch < 1) {
            failConnection(gen, 1011, "HELLO_ACK_INVALID");
            return;
        }
        Long interval = longValue(frame, "heartbeatIntervalMs");
        Long timeout = longValue(frame, "heartbeatTimeoutMs");
        synchronized (stateLock) {
            if (gen != generation || state != NodeState.HANDSHAKE || closing) {
                return;
            }
            connectionId = ackConnectionId;
            epoch = ackEpoch;
            heartbeatIntervalMs = interval != null && interval > 0 ? interval : 15_000L;
            heartbeatTimeoutMs = timeout != null && timeout > 0 ? timeout : 45_000L;
            lastHeartbeatAckNanos = System.nanoTime();
            reconnectAttempt = 0;
            cancelHandshakeLocked();
            state = NodeState.ESTABLISHED;
            scheduleHeartbeatLocked(gen);
        }
        flushPendingEvents(gen);
    }

    private void scheduleHeartbeatLocked(long gen) {
        cancelHeartbeatLocked();
        heartbeatTask = scheduler.schedule(() -> heartbeatTick(gen),
                Math.max(1L, heartbeatIntervalMs), TimeUnit.MILLISECONDS);
    }

    private void heartbeatTick(long gen) {
        String conn;
        long ep;
        synchronized (stateLock) {
            if (gen != generation || state != NodeState.ESTABLISHED || closing) {
                return;
            }
            long elapsedMs = (System.nanoTime() - lastHeartbeatAckNanos) / 1_000_000L;
            if (elapsedMs > heartbeatTimeoutMs) {
                failConnection(gen, 4408, "HEARTBEAT_TIMEOUT");
                return;
            }
            conn = connectionId;
            ep = epoch;
        }
        Map<String, Object> frame = new LinkedHashMap<>();
        frame.put("v", LatticeProtocol.FRAME_VERSION);
        frame.put("type", "heartbeat");
        frame.put("connectionId", conn);
        frame.put("epoch", ep);
        if (!sendSessionFrame(gen, conn, ep, frame)) {
            return;
        }
        synchronized (stateLock) {
            if (gen == generation && state == NodeState.ESTABLISHED && !closing) {
                scheduleHeartbeatLocked(gen);
            }
        }
    }

    private void handleClose(long gen, int code, String reason) {
        if (FATAL_CLOSE_CODES.contains(code)) {
            markFatal(gen, code, reason);
            return;
        }
        failConnection(gen, code, reason);
    }

    private void markFatal(long gen, int code, String reason) {
        synchronized (stateLock) {
            if (gen != generation || closing) {
                return;
            }
            fatal = true;
            state = NodeState.STOPPED;
            generation++;
            cancelTasksLocked();
            connectionId = null;
            epoch = 0;
        }
        log.warn("lattice node stopped permanently agentId={} closeCode={} reason={}",
                profile.agentId(), code, reason);
        cancelAllReplays();
        failAllInvokes(fatalException(code, reason));
        try {
            transport.close(code, reason);
        } catch (RuntimeException ignored) {
            // already closed by the peer
        }
        scheduler.shutdownNow();
        workers.shutdownNow();
    }

    private static LatticeException fatalException(int code, String reason) {
        String message = "gateway closed connection: " + reason;
        return switch (code) {
            case 4400 -> new LatticeException("E_UNSUPPORTED", message, false, 0, null, null);
            case 4401, 4403 -> new LatticeException("E_UNAUTHORIZED", message, false, 0, null, null);
            default -> new LatticeException("E_UNAVAILABLE", message, true, 0, null, null);
        };
    }

    private void failConnection(long gen, int code, String reason) {
        boolean shouldReconnect;
        synchronized (stateLock) {
            if (gen != generation || closing || fatal) {
                return;
            }
            cancelTasksLocked();
            state = NodeState.DISCONNECTED;
            connectionId = null;
            epoch = 0;
            generation++;
            reconnectAttempt++;
            cancelAllReplays();
            connectInternalLockedSchedule();
            shouldReconnect = true;
        }
        if (shouldReconnect) {
            log.debug("lattice node connection lost agentId={} code={} reason={}",
                    profile.agentId(), code, reason);
            try {
                transport.close(code, reason == null ? "" : reason);
            } catch (RuntimeException ignored) {
                // connection is already failing
            }
            failAllInvokes(new LatticeException("E_UNAVAILABLE",
                    "gateway connection lost", true, 0, null, null));
        }
    }

    private void connectInternalLockedSchedule() {
        if (closing || fatal) {
            return;
        }
        long delayMs = reconnectDelayMillis();
        reconnectTask = scheduler.schedule(() -> {
            synchronized (stateLock) {
                reconnectTask = null;
                if (closing || fatal || state != NodeState.DISCONNECTED) {
                    return;
                }
            }
            connectInternal();
        }, delayMs, TimeUnit.MILLISECONDS);
    }

    private long reconnectDelayMillis() {
        long base = baseReconnectDelay.toMillis();
        long max = maxReconnectDelay.toMillis();
        int exponent = Math.min(reconnectAttempt - 1, 30);
        long delay = base;
        for (int i = 0; i < exponent && delay < max; i++) {
            delay = Math.min(max, delay * 2);
        }
        delay = Math.min(max, Math.max(1, delay));
        if (jitter) {
            long spread = Math.max(1, delay / 4);
            delay = Math.max(1, delay - spread
                    + ThreadLocalRandom.current().nextLong(spread * 2 + 1));
        }
        return delay;
    }

    private void cancelTasksLocked() {
        cancelHandshakeLocked();
        cancelHeartbeatLocked();
        cancelReconnectLocked();
    }

    private void cancelReconnectLocked() {
        if (reconnectTask != null) {
            reconnectTask.cancel(false);
            reconnectTask = null;
        }
    }

    private void cancelHandshakeLocked() {
        if (handshakeTask != null) {
            handshakeTask.cancel(false);
            handshakeTask = null;
        }
    }

    private void cancelHeartbeatLocked() {
        if (heartbeatTask != null) {
            heartbeatTask.cancel(false);
            heartbeatTask = null;
        }
    }

    // ---------------------------------------------------------------- events

    private void flushPendingEvents(long gen) {
        synchronized (eventLock) {
            for (PendingEvent pending : new ArrayList<>(pendingEvents.values())) {
                if (!isEstablished()) {
                    return;
                }
                if (pending.sentGeneration == gen) {
                    continue;
                }
                sendEventFrame(gen, pending.event);
            }
        }
    }

    private static Map<String, Object> eventFrame(StreamEvent event, String conn, long ep) {
        Map<String, Object> frame = new LinkedHashMap<>();
        frame.put("v", LatticeProtocol.FRAME_VERSION);
        frame.put("type", "event");
        frame.put("eventId", event.eventId());
        frame.put("streamId", event.streamId());
        frame.put("sequence", event.sequence());
        putIfPresent(frame, "commandId", event.commandId());
        putIfPresent(frame, "correlationId", event.correlationId());
        frame.put("payload", event.payload());
        frame.put("connectionId", conn);
        frame.put("epoch", ep);
        return frame;
    }

    private static void validateEventFrame(StreamEvent event) {
        // Reserve ample room for real connectionId/epoch values when not connected yet.
        ensureFrameFits(eventFrame(event, "x".repeat(256), Long.MAX_VALUE), "event frame");
    }

    private boolean sendEventFrame(long gen, StreamEvent event) {
        String conn;
        long ep;
        synchronized (stateLock) {
            if (gen != generation || state != NodeState.ESTABLISHED || connectionId == null
                    || closing) {
                return false;
            }
            conn = connectionId;
            ep = epoch;
        }
        long previousGeneration = 0L;
        synchronized (eventLock) {
            PendingEvent pending = pendingEvents.get(
                    new PendingEventKey(event.streamId(), event.eventId()));
            if (pending != null) {
                previousGeneration = pending.sentGeneration;
                pending.sentGeneration = gen;
            }
        }
        boolean sent = sendSessionFrame(gen, conn, ep, eventFrame(event, conn, ep));
        if (!sent) {
            synchronized (eventLock) {
                PendingEvent pending = pendingEvents.get(
                        new PendingEventKey(event.streamId(), event.eventId()));
                if (pending != null && pending.sentGeneration == gen) {
                    pending.sentGeneration = previousGeneration;
                }
            }
        }
        return sent;
    }

    private void handleSubscribe(long gen, Map<String, Object> frame) {
        if (!matchesCurrent(frame)) {
            sendError(gen, "E_CONFLICT", "subscribe connectionId/epoch is not current", null, null);
            return;
        }
        String subscriptionId = rawRequiredText(frame, "subscriptionId");
        String streamId = rawRequiredText(frame, "streamId");
        if (subscriptionId == null || streamId == null) {
            sendError(gen, "E_VALIDATION", "subscribe requires subscriptionId and streamId",
                    null, null);
            return;
        }
        long sinceSeq = 0L;
        if (frame.get("sinceSeq") != null) {
            Long parsed = longValue(frame, "sinceSeq");
            if (parsed == null || parsed < 0) {
                sendError(gen, "E_VALIDATION", "subscribe sinceSeq must be a non-negative integer",
                        null, null);
                return;
            }
            sinceSeq = parsed;
        }
        if (eventReplayHandler != null) {
            SubscribeRequest request;
            synchronized (stateLock) {
                if (gen != generation || state != NodeState.ESTABLISHED
                        || connectionId == null || closing) {
                    return;
                }
                request = new SubscribeRequest(subscriptionId, streamId, sinceSeq,
                        connectionId, epoch, frame);
                subscriptions.put(subscriptionId, streamId);
            }
            startReplay(gen, request);
            return;
        }
        subscriptions.put(subscriptionId, streamId);
        List<StreamEvent> replay = new ArrayList<>();
        synchronized (eventLock) {
            Deque<StreamEvent> buffer = streamBuffers.get(streamId);
            if (buffer != null) {
                for (StreamEvent event : buffer) {
                    if (event.sequence() > sinceSeq) {
                        replay.add(event);
                    }
                }
            }
            for (StreamEvent event : replay) {
                sendEventFrame(gen, event);
            }
        }
    }

    private void handleUnsubscribe(long gen, Map<String, Object> frame) {
        if (!matchesCurrent(frame)) {
            return;
        }
        String subscriptionId = rawRequiredText(frame, "subscriptionId");
        if (subscriptionId == null) {
            return;
        }
        synchronized (stateLock) {
            if (gen != generation || state != NodeState.ESTABLISHED || closing) {
                return;
            }
            subscriptions.remove(subscriptionId);
        }
        cancelReplay(subscriptionId, gen);
    }

    private void startReplay(long gen, SubscribeRequest request) {
        ReplayContext context = new ReplayContext(gen, request);
        ReplayContext previous;
        synchronized (replayLock) {
            if (gen != generation || fatal || closing || state != NodeState.ESTABLISHED
                    || connectionId == null
                    || !connectionId.equals(request.connectionId())
                    || epoch != request.epoch()) {
                context.cancel();
                return;
            }
            previous = activeReplays.put(request.subscriptionId(), context);
        }
        if (previous != null) {
            previous.cancel();
        }
        try {
            workers.execute(() -> runReplay(context));
        } catch (RuntimeException rejected) {
            synchronized (replayLock) {
                activeReplays.remove(request.subscriptionId(), context);
            }
            context.cancel();
            log.warn("event replay scheduling failed agentId={} streamId={} subscriptionId={}: {}",
                    profile.agentId(), request.streamId(), request.subscriptionId(),
                    rejected.getClass().getSimpleName());
        }
    }

    private void runReplay(ReplayContext context) {
        try {
            if (!context.isCancelled()) {
                eventReplayHandler.replay(context.request, context);
            }
        } catch (RuntimeException failure) {
            log.warn("event replay handler failed agentId={} streamId={} subscriptionId={}: {}",
                    profile.agentId(), context.request.streamId(),
                    context.request.subscriptionId(), failure.getClass().getSimpleName());
        } finally {
            context.cancel();
            synchronized (replayLock) {
                activeReplays.remove(context.request.subscriptionId(), context);
            }
        }
    }

    private void cancelReplay(String subscriptionId, long expectedGen) {
        ReplayContext context;
        synchronized (replayLock) {
            ReplayContext existing = activeReplays.get(subscriptionId);
            if (existing == null || existing.gen != expectedGen) {
                return;
            }
            context = activeReplays.remove(subscriptionId);
        }
        if (context != null) {
            context.cancel();
        }
    }

    private void cancelAllReplays() {
        List<ReplayContext> contexts;
        synchronized (replayLock) {
            if (activeReplays.isEmpty()) {
                return;
            }
            contexts = new ArrayList<>(activeReplays.values());
            activeReplays.clear();
        }
        for (ReplayContext context : contexts) {
            context.cancel();
        }
    }

    private void handleEventAck(long gen, Map<String, Object> frame) {
        if (!matchesCurrent(frame)) {
            return;
        }
        String eventId = rawRequiredText(frame, "eventId");
        if (eventId == null) {
            log.debug("ignoring event_ack without eventId");
            return;
        }
        String streamId = rawRequiredText(frame, "streamId");
        if (streamId == null) {
            log.debug("ignoring event_ack without streamId eventId={}", eventId);
            return;
        }
        Long sequence = longValue(frame, "sequence");
        if (sequence == null || sequence <= 0) {
            log.debug("ignoring event_ack with invalid sequence streamId={} eventId={}",
                    streamId, eventId);
            return;
        }
        PendingEventKey key = new PendingEventKey(streamId, eventId);
        synchronized (eventLock) {
            PendingEvent pending = pendingEvents.get(key);
            if (pending == null || pending.event.sequence() != sequence) {
                log.debug("ignoring event_ack with unknown or mismatched event streamId={} eventId={} sequence={}",
                        streamId, eventId, sequence);
                return;
            }
            if (pending.sentGeneration != gen) {
                log.debug("ignoring event_ack for unsent event streamId={} eventId={} sequence={}",
                        streamId, eventId, sequence);
                return;
            }
            pendingEvents.remove(key);
        }
    }

    // ---------------------------------------------------------------- catalog / commands

    private void handleCatalogRequest(long gen, Map<String, Object> frame) {
        if (!matchesCurrent(frame)) {
            sendError(gen, "E_CONFLICT", "catalog.request connectionId/epoch is not current",
                    null, null);
            return;
        }
        String requestId = rawRequiredText(frame, "requestId");
        if (requestId == null) {
            sendError(gen, "E_VALIDATION", "catalog.request requires requestId", null, null);
            return;
        }
        String sourceRef = rawString(frame, "sourceRef");
        CatalogRequest request = new CatalogRequest(requestId, sourceRef, frame);
        String conn;
        long ep;
        synchronized (stateLock) {
            if (gen != generation || state != NodeState.ESTABLISHED || connectionId == null) {
                return;
            }
            conn = connectionId;
            ep = epoch;
        }
        workers.execute(() -> {
            Map<String, Object> response = new LinkedHashMap<>();
            response.put("v", LatticeProtocol.FRAME_VERSION);
            response.put("type", "catalog.response");
            response.put("requestId", requestId);
            response.put("connectionId", conn);
            response.put("epoch", ep);
            try {
                List<OperationDescriptor> operations = catalogHandler.catalog(request);
                LatticeValidator.validateCatalog(operations, validationMode);
                List<Map<String, Object>> encoded = new ArrayList<>();
                for (OperationDescriptor descriptor : operations) {
                    encoded.add(JsonSupport.mapper().convertValue(descriptor, MAP_TYPE));
                }
                response.put("operations", encoded);
                ensureFrameFits(response, "catalog response");
            } catch (IllegalArgumentException invalid) {
                log.warn("catalog validation failed agentId={} requestId={}: {}",
                        profile.agentId(), requestId, invalid.getMessage());
                response.put("operations", List.of());
                Map<String, Object> error = new LinkedHashMap<>();
                error.put("code", "E_VALIDATION");
                error.put("message", truncate(invalid.getMessage(), 1024,
                        "operation catalog is invalid"));
                response.put("error", error);
            } catch (RuntimeException failure) {
                log.warn("catalog handler failed agentId={} requestId={}: {}",
                        profile.agentId(), requestId, failure.getClass().getSimpleName());
                response.put("operations", List.of());
                Map<String, Object> error = new LinkedHashMap<>();
                error.put("code", "E_UNAVAILABLE");
                error.put("message", "operation catalog unavailable");
                response.put("error", error);
            }
            sendSessionFrame(gen, conn, ep, response);
        });
    }

    private void handleCommandFrame(long gen, Map<String, Object> frame) {
        String correlationIdRaw = rawString(frame, "correlationId");
        String correlationId = correlationIdRaw == null || correlationIdRaw.isBlank()
                ? null : correlationIdRaw;
        String commandIdRaw = rawString(frame, "commandId");
        String echoCorrelationId = echoableId(correlationIdRaw);
        String echoCommandId = echoableId(commandIdRaw);
        Object rawConnection = frame.get("connectionId");
        Object rawEpoch = frame.get("epoch");
        boolean validConnection = rawConnection instanceof String text && !text.isBlank();
        Long parsedEpoch = rawEpoch instanceof Number number ? integralLongValue(number) : null;
        boolean validEpoch = parsedEpoch != null && parsedEpoch >= 1;
        if (!validConnection || !validEpoch) {
            sendError(gen, "E_VALIDATION", "command requires connectionId and epoch",
                    echoCorrelationId, echoCommandId);
            return;
        }
        if (!matchesCurrent(frame)) {
            sendError(gen, "E_CONFLICT", "command connectionId/epoch is not current",
                    echoCorrelationId, echoCommandId);
            return;
        }
        if (commandIdRaw == null || commandIdRaw.isBlank()) {
            sendError(gen, "E_VALIDATION", "command requires commandId", echoCorrelationId, null);
            return;
        }
        if (commandIdRaw.length() > 256
                || (correlationIdRaw != null && correlationIdRaw.length() > 256)) {
            sendError(gen, "E_VALIDATION", "commandId/correlationId 长度不能超过 256",
                    echoCorrelationId, echoCommandId);
            return;
        }
        String operation = rawRequiredText(frame, "operation");
        if (operation == null) {
            sendError(gen, "E_VALIDATION", "command requires operation",
                    correlationId, commandIdRaw);
            return;
        }
        Map<String, Object> args;
        Map<String, Object> headers;
        try {
            args = requiredMap(frame, "args");
            headers = mapValue(frame, "headers");
        } catch (IllegalArgumentException invalid) {
            sendError(gen, "E_VALIDATION", invalid.getMessage(), correlationId, commandIdRaw);
            return;
        }
        Instant deadlineAt;
        try {
            deadlineAt = rawInstantValue(frame, "deadlineAt");
        } catch (IllegalArgumentException invalid) {
            sendError(gen, "E_VALIDATION", invalid.getMessage(), correlationId, commandIdRaw);
            return;
        }
        NodeCommandRequest request = new NodeCommandRequest(
                commandIdRaw,
                correlationId,
                rawOptionalText(frame, "idempotencyKey"),
                rawString(frame, "sourceRef"),
                rawOptionalText(frame, "sourceAgentId"),
                rawOptionalText(frame, "targetAgentId"),
                operation,
                args,
                headers,
                deadlineAt);
        String conn;
        long ep;
        synchronized (stateLock) {
            if (gen != generation || state != NodeState.ESTABLISHED || connectionId == null) {
                return;
            }
            conn = connectionId;
            ep = epoch;
        }
        workers.execute(() -> executeCommand(gen, conn, ep, request));
    }

    private static String echoableId(String value) {
        return value == null || value.isBlank() || value.length() > 256 ? null : value;
    }

    private void executeCommand(long gen, String conn, long ep, NodeCommandRequest request) {
        if (commandHandler == null) {
            if (!sendAck(gen, conn, ep, request.commandId())) {
                return;
            }
            sendResultReply(gen, conn, ep, request,
                    CommandReply.failure("E_UNSUPPORTED", "no command handler configured"));
            return;
        }
        CommandDecision decision;
        try {
            decision = commandHandler.beforeAck(request);
        } catch (RuntimeException failure) {
            log.warn("command beforeAck failed agentId={} commandId={} operation={}: {}",
                    profile.agentId(), request.commandId(), request.operation(),
                    failure.getClass().getSimpleName());
            decision = null;
        }
        if (decision == null) {
            if (!sendAck(gen, conn, ep, request.commandId())) {
                return;
            }
            sendResultReply(gen, conn, ep, request,
                    CommandReply.failure("E_INTERNAL", "command handler failed"));
            return;
        }
        switch (decision.action()) {
            case ACK_ONLY -> {
                sendAck(gen, conn, ep, request.commandId());
            }
            case RESULT_ONLY -> {
                CommandReply reply = decision.reply();
                if (reply == null) {
                    reply = CommandReply.failure("E_INTERNAL", "command decision returned null reply");
                }
                sendResultReply(gen, conn, ep, request, reply);
            }
            case ACK_AND_HANDLE -> {
                if (!sendAck(gen, conn, ep, request.commandId())) {
                    return;
                }
                CommandReply reply;
                try {
                    reply = commandHandler.handle(request);
                    if (reply == null) {
                        reply = CommandReply.failure("E_INTERNAL", "command handler returned null");
                    }
                } catch (RuntimeException failure) {
                    log.warn("command handler failed agentId={} commandId={} operation={}: {}",
                            profile.agentId(), request.commandId(), request.operation(),
                            failure.getClass().getSimpleName());
                    reply = CommandReply.failure("E_INTERNAL", "command handler failed");
                }
                sendResultReply(gen, conn, ep, request, reply);
            }
        }
    }

    private boolean sendAck(long gen, String conn, long ep, String commandId) {
        Map<String, Object> ack = new LinkedHashMap<>();
        ack.put("v", LatticeProtocol.FRAME_VERSION);
        ack.put("type", "ack");
        ack.put("commandId", commandId);
        ack.put("accepted", true);
        ack.put("connectionId", conn);
        ack.put("epoch", ep);
        return sendSessionFrame(gen, conn, ep, ack);
    }

    private void sendResultReply(long gen, String conn, long ep, NodeCommandRequest request,
                                 CommandReply reply) {
        Runnable afterResult = reply.afterResult();
        Map<String, Object> result = resultFrame(conn, ep, request, reply);
        if (!frameFits(result, RELAY_HEADROOM_BYTES)) {
            log.warn("command result exceeds frame limit agentId={} commandId={}",
                    profile.agentId(), request.commandId());
            result = resultFrame(conn, ep, request,
                    CommandReply.failure("E_VALIDATION", "command result exceeds max frame size"));
        }
        sendSessionFrame(gen, conn, ep, result);
        if (afterResult != null) {
            try {
                afterResult.run();
            } catch (RuntimeException failure) {
                log.warn("command afterResult failed agentId={} commandId={}: {}",
                        profile.agentId(), request.commandId(), failure.getClass().getSimpleName());
            }
        }
    }

    private static Map<String, Object> resultFrame(String conn, long ep,
                                                   NodeCommandRequest request, CommandReply reply) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("v", LatticeProtocol.FRAME_VERSION);
        result.put("type", "result");
        result.put("commandId", request.commandId());
        putIfPresent(result, "correlationId", request.correlationId());
        result.put("connectionId", conn);
        result.put("epoch", ep);
        result.put("result", reply.result());
        if (reply.failed()) {
            result.put("error", reply.error());
        }
        return result;
    }

    private void handleErrorFrame(Map<String, Object> frame) {
        String code = text(frame, "code");
        String message = text(frame, "message");
        String correlationId = rawOptionalText(frame, "correlationId");
        String commandId = rawOptionalText(frame, "commandId");
        String frameType = text(frame, "frameType");
        log.warn("gateway error agentId={} code={} message={} frameType={} commandId={} correlationId={}",
                profile.agentId(), code, message, frameType, commandId, correlationId);
        if ("event".equals(frameType)) {
            handleEventErrorFrame(frame);
            return;
        }
        if (frameType != null && !"command.request".equals(frameType)) {
            return;
        }
        if ((frame.get("connectionId") != null || frame.get("epoch") != null)
                && !matchesCurrent(frame)) {
            return;
        }
        LinkedHashSet<PendingInvoke> matched = new LinkedHashSet<>();
        if (correlationId != null) {
            PendingInvoke direct = invokesByCorrelation.get(correlationId);
            if (direct != null) {
                matched.add(direct);
            }
        }
        if (commandId != null) {
            Set<String> correlations = correlationsByCommand.get(commandId);
            if (correlations != null) {
                for (String mapped : new ArrayList<>(correlations)) {
                    PendingInvoke pending = invokesByCorrelation.get(mapped);
                    if (pending != null) {
                        matched.add(pending);
                    }
                }
            }
        }
        if (matched.isEmpty()) {
            return;
        }
        Object errorNode = frame.get("error");
        String finalCode = code;
        String finalMessage = message;
        boolean retryable = Boolean.TRUE.equals(frame.get("retryable"));
        if (errorNode instanceof Map<?, ?> error) {
            Object rawCode = error.get("code");
            if (rawCode instanceof String text && !text.isBlank()) {
                finalCode = text;
            }
            Object rawMessage = error.get("message");
            if (rawMessage instanceof String text && !text.isBlank()) {
                finalMessage = text;
            }
            if (error.get("retryable") instanceof Boolean flag) {
                retryable = flag;
            }
        }
        String resolvedCode = finalCode == null ? "E_UNKNOWN" : finalCode;
        String resolvedMessage = finalMessage == null ? "gateway error" : finalMessage;
        for (PendingInvoke pending : matched) {
            removePendingInvoke(pending.correlationId);
            if (!pending.future.isDone()) {
                pending.future.completeExceptionally(new LatticeException(
                        resolvedCode, resolvedMessage, retryable, 0,
                        pending.correlationId, null));
            }
        }
        if (commandId != null) {
            correlationsByCommand.remove(commandId);
        }
    }

    private void handleEventErrorFrame(Map<String, Object> frame) {
        String eventId = rawRequiredText(frame, "eventId");
        String streamId = rawRequiredText(frame, "streamId");
        if (eventId == null || streamId == null) {
            log.debug("ignoring event error without eventId/streamId");
            return;
        }
        PendingEvent removed;
        synchronized (eventLock) {
            removed = pendingEvents.remove(new PendingEventKey(streamId, eventId));
            Deque<StreamEvent> buffer = streamBuffers.get(streamId);
            if (buffer != null) {
                buffer.removeIf(event -> event.eventId().equals(eventId));
            }
        }
        if (removed == null) {
            return;
        }
        String code = text(frame, "code");
        String message = text(frame, "message");
        boolean retryable = Boolean.TRUE.equals(frame.get("retryable"));
        Object errorNode = frame.get("error");
        if (errorNode instanceof Map<?, ?> error) {
            Object rawCode = error.get("code");
            if (rawCode instanceof String text && !text.isBlank()) {
                code = text;
            }
            Object rawMessage = error.get("message");
            if (rawMessage instanceof String text && !text.isBlank()) {
                message = text;
            }
            if (error.get("retryable") instanceof Boolean flag) {
                retryable = flag;
            }
        }
        LatticeException failure = new LatticeException(
                code == null ? "E_UNKNOWN" : code,
                message == null ? "gateway rejected event" : message,
                retryable, 0, null, null);
        log.warn("gateway rejected event agentId={} streamId={} eventId={} code={} message={}",
                profile.agentId(), streamId, eventId, failure.code(), failure.getMessage());
        if (eventErrorHandler != null) {
            try {
                eventErrorHandler.onEventError(removed.event, failure);
            } catch (RuntimeException callbackFailure) {
                log.warn("event error handler failed: {}",
                        callbackFailure.getClass().getSimpleName());
            }
        }
    }

    // ---------------------------------------------------------------- node invoke responses

    private void handleCommandAccepted(long gen, Map<String, Object> frame) {
        if (!matchesCurrent(frame)) {
            return;
        }
        String correlationId = rawOptionalText(frame, "correlationId");
        if (correlationId == null) {
            return;
        }
        PendingInvoke pending = invokesByCorrelation.get(correlationId);
        if (pending == null) {
            return;
        }
        String status = text(frame, "status");
        String commandId = rawOptionalText(frame, "commandId");
        if ("REJECTED".equalsIgnoreCase(status)) {
            removePendingInvoke(correlationId);
            Map<String, Object> error = mapValueOrNull(frame, "error");
            String code = "E_REJECTED";
            String message = "command rejected";
            boolean retryable = false;
            if (error != null) {
                if (error.get("code") instanceof String text && !text.isBlank()) {
                    code = text;
                }
                if (error.get("message") instanceof String text && !text.isBlank()) {
                    message = text;
                }
                if (error.get("retryable") instanceof Boolean flag) {
                    retryable = flag;
                }
            }
            if (!pending.future.isDone()) {
                pending.future.completeExceptionally(new LatticeException(
                        code, message, retryable, 0, correlationId, null));
            }
            return;
        }
        if (commandId != null) {
            pending.commandId = commandId;
            addCommandCorrelation(commandId, correlationId);
            CachedResult cached = peekOrphanResult(commandId);
            if (cached != null) {
                completePendingFromCached(pending, commandId, cached);
            }
        }
    }

    private void handleCommandResult(long gen, Map<String, Object> frame) {
        if (!matchesCurrent(frame)) {
            return;
        }
        String commandId = rawOptionalText(frame, "commandId");
        List<String> commandIds = stringList(frame, "commandIds");
        String correlationId = rawOptionalText(frame, "correlationId");
        Map<String, Object> result = mapValueOrNull(frame, "result");
        String errorCode = null;
        String errorMessage = null;
        Object errorNode = frame.get("error");
        if (errorNode instanceof Map<?, ?> error) {
            Object rawCode = error.get("code");
            if (rawCode instanceof String text && !text.isBlank()) {
                errorCode = text;
            }
            Object rawMessage = error.get("message");
            if (rawMessage instanceof String text && !text.isBlank()) {
                errorMessage = text;
            }
        } else if (errorNode instanceof String text && !text.isBlank()) {
            errorCode = text;
        }
        String resultId = rawOptionalText(frame, "resultId");
        CachedResult cached = new CachedResult(result, errorCode, errorMessage, resultId,
                System.nanoTime(), resultSizeBytes(result));

        List<String> effectiveIds = new ArrayList<>();
        if (commandId != null) {
            effectiveIds.add(commandId);
        }
        for (String id : commandIds) {
            if (!effectiveIds.contains(id)) {
                effectiveIds.add(id);
            }
        }

        LinkedHashSet<PendingInvoke> matched = new LinkedHashSet<>();
        Map<String, String> commandIdByCorrelation = new HashMap<>();
        for (String id : effectiveIds) {
            Set<String> correlations = correlationsByCommand.get(id);
            if (correlations == null) {
                continue;
            }
            for (String corr : new ArrayList<>(correlations)) {
                PendingInvoke pending = invokesByCorrelation.get(corr);
                if (pending != null) {
                    matched.add(pending);
                    commandIdByCorrelation.putIfAbsent(corr, id);
                }
            }
        }
        if (matched.isEmpty() && correlationId != null) {
            PendingInvoke pending = invokesByCorrelation.get(correlationId);
            if (pending != null) {
                matched.add(pending);
                if (commandId != null) {
                    commandIdByCorrelation.put(correlationId, commandId);
                }
            }
        }
        if (matched.isEmpty()) {
            if (!effectiveIds.isEmpty()) {
                cacheOrphanResult(effectiveIds, cached);
            }
            return;
        }
        Set<String> matchedIds = new LinkedHashSet<>();
        for (PendingInvoke pending : matched) {
            String matchedId = commandIdByCorrelation.getOrDefault(pending.correlationId,
                    pending.commandId);
            if (matchedId != null) {
                matchedIds.add(matchedId);
            }
            removePendingInvoke(pending.correlationId);
            CommandOutcome outcome = new CommandOutcome(
                    matchedId,
                    pending.correlationId,
                    errorCode == null ? "SUCCEEDED" : "FAILED",
                    false,
                    result,
                    errorCode,
                    errorMessage,
                    resultId);
            if (!pending.future.isDone()) {
                pending.future.complete(outcome);
            }
        }
        Set<String> matchedIdempotencyKeys = new LinkedHashSet<>();
        for (PendingInvoke pending : matched) {
            if (pending.idempotencyKey != null) {
                matchedIdempotencyKeys.add(pending.idempotencyKey);
            }
        }
        boolean lateAcceptedPossible = !matchedIdempotencyKeys.isEmpty()
                && invokesByCorrelation.values().stream().anyMatch(pending ->
                        pending.commandId == null && pending.idempotencyKey != null
                                && matchedIdempotencyKeys.contains(pending.idempotencyKey));
        for (String id : matchedIds) {
            correlationsByCommand.remove(id);
        }
        if (lateAcceptedPossible) {
            for (String id : effectiveIds) {
                cacheOrphanResult(List.of(id), cached);
            }
        } else {
            List<String> unmatched = new ArrayList<>();
            for (String id : effectiveIds) {
                if (!matchedIds.contains(id)) {
                    unmatched.add(id);
                }
            }
            if (!unmatched.isEmpty()) {
                cacheOrphanResult(unmatched, cached);
            }
        }
    }

    private void completePendingFromCached(PendingInvoke pending, String commandId,
                                           CachedResult cached) {
        removePendingInvoke(pending.correlationId);
        if (!pending.future.isDone()) {
            pending.future.complete(new CommandOutcome(
                    commandId,
                    pending.correlationId,
                    cached.errorCode() == null ? "SUCCEEDED" : "FAILED",
                    false,
                    cached.result(),
                    cached.errorCode(),
                    cached.errorMessage(),
                    cached.resultId()));
        }
    }

    private void addCommandCorrelation(String commandId, String correlationId) {
        correlationsByCommand.compute(commandId, (id, set) -> {
            Set<String> actual = set == null ? ConcurrentHashMap.newKeySet() : set;
            actual.add(correlationId);
            return actual;
        });
    }

    private void removeCommandCorrelation(String commandId, String correlationId) {
        if (commandId == null) {
            return;
        }
        correlationsByCommand.computeIfPresent(commandId, (id, set) -> {
            set.remove(correlationId);
            return set.isEmpty() ? null : set;
        });
    }

    private static long resultSizeBytes(Map<String, Object> result) {
        try {
            return JsonSupport.write(result).getBytes(StandardCharsets.UTF_8).length;
        } catch (RuntimeException invalid) {
            return 0L;
        }
    }

    private void cacheOrphanResult(List<String> commandIds, CachedResult cached) {
        synchronized (orphanResults) {
            pruneOrphanResultsLocked();
            for (String id : commandIds) {
                orphanResults.remove(id);
                orphanResults.put(id, cached);
            }
            pruneOrphanResultsLocked();
        }
    }

    private CachedResult peekOrphanResult(String commandId) {
        synchronized (orphanResults) {
            pruneOrphanResultsLocked();
            return orphanResults.get(commandId);
        }
    }

    private void clearOrphanResults() {
        synchronized (orphanResults) {
            orphanResults.clear();
        }
    }

    private void pruneOrphanResultsLocked() {
        long now = System.nanoTime();
        orphanResults.entrySet().removeIf(entry ->
                now - entry.getValue().createdNanos() > ORPHAN_RESULT_TTL_NANOS);
        long totalBytes = 0L;
        for (CachedResult cached : orphanResults.values()) {
            totalBytes += cached.sizeBytes();
        }
        java.util.Iterator<Map.Entry<String, CachedResult>> iterator =
                orphanResults.entrySet().iterator();
        while (iterator.hasNext()
                && (orphanResults.size() > MAX_ORPHAN_RESULTS
                || totalBytes > MAX_ORPHAN_RESULT_BYTES)) {
            Map.Entry<String, CachedResult> eldest = iterator.next();
            totalBytes -= eldest.getValue().sizeBytes();
            iterator.remove();
        }
    }

    private void pendingTimeout(String correlationId) {
        PendingInvoke pending = invokesByCorrelation.get(correlationId);
        if (pending == null) {
            return;
        }
        removePendingInvoke(correlationId);
        if (!pending.future.isDone()) {
            pending.future.completeExceptionally(new LatticeException(
                    "E_UNKNOWN", "command result timed out", true, 0, correlationId, null));
        }
    }

    private void removePendingInvoke(String correlationId) {
        PendingInvoke removed = invokesByCorrelation.remove(correlationId);
        if (removed != null) {
            if (removed.commandId != null) {
                removeCommandCorrelation(removed.commandId, correlationId);
            }
            if (removed.timeoutTask != null) {
                removed.timeoutTask.cancel(false);
            }
        }
    }

    private void failAllInvokes(LatticeException failure) {
        for (String correlationId : new ArrayList<>(invokesByCorrelation.keySet())) {
            PendingInvoke pending = invokesByCorrelation.get(correlationId);
            if (pending != null) {
                removePendingInvoke(correlationId);
                if (!pending.future.isDone()) {
                    pending.future.completeExceptionally(failure);
                }
            }
        }
        correlationsByCommand.clear();
        clearOrphanResults();
    }

    // ---------------------------------------------------------------- frame helpers

    private boolean sendSessionFrame(long gen, String conn, long ep, Map<String, Object> frame) {
        synchronized (stateLock) {
            if (gen != generation || closing || state != NodeState.ESTABLISHED
                    || !Objects.equals(connectionId, conn) || epoch != ep) {
                return false;
            }
        }
        return writeFrame(gen, frame);
    }

    private boolean writeFrame(long gen, Map<String, Object> frame) {
        String json = encodeFrame(frame);
        if (json == null) {
            return false;
        }
        synchronized (writeLock) {
            if (gen != generation || closing) {
                return false;
            }
            try {
                transport.sendText(json);
                return true;
            } catch (RuntimeException failure) {
                log.warn("gateway write failed agentId={} type={}: {}",
                        profile.agentId(), frame.get("type"), failure.getClass().getSimpleName());
                failConnection(gen, 1011, "WRITE_FAILED");
                return false;
            }
        }
    }

    private String encodeFrame(Map<String, Object> frame) {
        try {
            String json = JsonSupport.write(frame);
            if (json.getBytes(StandardCharsets.UTF_8).length > LatticeProtocol.MAX_FRAME_BYTES) {
                log.warn("gateway frame exceeds {} bytes: type={}",
                        LatticeProtocol.MAX_FRAME_BYTES, frame.get("type"));
                return null;
            }
            return json;
        } catch (RuntimeException invalid) {
            log.warn("gateway frame serialization failed: {}",
                    invalid.getClass().getSimpleName());
            return null;
        }
    }

    private void sendError(long gen, String code, String message,
                           String correlationId, String commandId) {
        Map<String, Object> error = new LinkedHashMap<>();
        error.put("v", LatticeProtocol.FRAME_VERSION);
        error.put("type", "error");
        error.put("code", code);
        error.put("message", message);
        error.put("retryable", "E_UNAVAILABLE".equals(code) || "E_UNKNOWN".equals(code));
        putIfPresent(error, "correlationId", correlationId);
        putIfPresent(error, "commandId", commandId);
        String conn = connectionId;
        if (conn != null && epoch > 0) {
            error.put("connectionId", conn);
            error.put("epoch", epoch);
        }
        writeFrame(gen, error);
    }

    private boolean matchesCurrent(Map<String, Object> frame) {
        String current = connectionId;
        if (current == null || state != NodeState.ESTABLISHED) {
            return false;
        }
        Object frameConnection = frame.get("connectionId");
        Long parsedEpoch = longValue(frame, "epoch");
        return frameConnection instanceof String text && text.equals(current)
                && parsedEpoch != null && parsedEpoch == epoch;
    }

    private static String text(Map<String, Object> frame, String key) {
        Object value = frame.get(key);
        if (value == null) {
            return null;
        }
        String text = String.valueOf(value).trim();
        return text.isEmpty() ? null : text;
    }

    private static String rawString(Map<String, Object> frame, String key) {
        Object value = frame.get(key);
        return value instanceof String string ? string : null;
    }

    private static String rawRequiredText(Map<String, Object> frame, String key) {
        String value = rawString(frame, key);
        return value == null || value.isBlank() ? null : value;
    }

    private static String rawOptionalText(Map<String, Object> frame, String key) {
        String value = rawString(frame, key);
        return value == null || value.isBlank() ? null : value;
    }

    private static Long longValue(Map<String, Object> frame, String key) {
        Object value = frame.get(key);
        if (value instanceof Number number) {
            return integralLongValue(number);
        }
        if (value instanceof String string && !string.isBlank()) {
            try {
                return Long.parseLong(string.trim());
            } catch (NumberFormatException ignored) {
                return null;
            }
        }
        return null;
    }

    private static Long integralLongValue(Number number) {
        if (number instanceof Byte || number instanceof Short
                || number instanceof Integer || number instanceof Long) {
            return number.longValue();
        }
        try {
            return new BigDecimal(number.toString()).longValueExact();
        } catch (NumberFormatException | ArithmeticException invalid) {
            return null;
        }
    }

    private static Map<String, Object> mapValue(Map<String, Object> frame, String key) {
        if (!frame.containsKey(key) || frame.get(key) == null) {
            return Map.of();
        }
        Object value = frame.get(key);
        if (!(value instanceof Map<?, ?> map)) {
            throw new IllegalArgumentException(key + " must be a JSON object");
        }
        return JsonSupport.copyMap(map);
    }

    private static Map<String, Object> requiredMap(Map<String, Object> frame, String key) {
        if (!frame.containsKey(key) || frame.get(key) == null) {
            throw new IllegalArgumentException(key + " must be a JSON object");
        }
        Object value = frame.get(key);
        if (!(value instanceof Map<?, ?> map)) {
            throw new IllegalArgumentException(key + " must be a JSON object");
        }
        return JsonSupport.copyMap(map);
    }

    private static Map<String, Object> mapValueOrNull(Map<String, Object> frame, String key) {
        try {
            if (!frame.containsKey(key) || frame.get(key) == null) {
                return null;
            }
            return mapValue(frame, key);
        } catch (IllegalArgumentException invalid) {
            return null;
        }
    }

    private static Instant rawInstantValue(Map<String, Object> frame, String key) {
        Object raw = frame.get(key);
        if (raw == null) {
            return null;
        }
        if (!(raw instanceof String value) || value.isBlank()) {
            throw new IllegalArgumentException(key + " must be an ISO-8601 instant");
        }
        try {
            return Instant.parse(value);
        } catch (RuntimeException invalid) {
            throw new IllegalArgumentException(key + " must be an ISO-8601 instant");
        }
    }

    private static List<String> stringList(Map<String, Object> frame, String key) {
        if (!frame.containsKey(key) || frame.get(key) == null) {
            return List.of();
        }
        Object value = frame.get(key);
        if (!(value instanceof List<?> list)) {
            return List.of();
        }
        List<String> result = new ArrayList<>();
        for (Object item : list) {
            if (item instanceof String text && !text.isBlank()) {
                result.add(text);
            }
        }
        return result;
    }

    private static boolean frameFits(Map<String, Object> frame, int headroomBytes) {
        try {
            return JsonSupport.write(frame).getBytes(StandardCharsets.UTF_8).length
                    <= Math.max(1, LatticeProtocol.MAX_FRAME_BYTES - headroomBytes);
        } catch (RuntimeException invalid) {
            return false;
        }
    }

    private static void ensureFrameFits(Map<String, Object> frame, String description) {
        ensureFrameFits(frame, description, 0);
    }

    private static void ensureFrameFits(Map<String, Object> frame, String description,
                                        int headroomBytes) {
        String json;
        try {
            json = JsonSupport.write(frame);
        } catch (RuntimeException invalid) {
            throw new IllegalArgumentException(description + " cannot be serialized", invalid);
        }
        int limit = Math.max(1, LatticeProtocol.MAX_FRAME_BYTES - headroomBytes);
        if (json.getBytes(StandardCharsets.UTF_8).length > limit) {
            throw new IllegalArgumentException(description + " exceeds " + limit + " bytes");
        }
    }

    private static String truncate(String value, int maxChars, String fallback) {
        if (value == null || value.isBlank()) {
            return fallback;
        }
        return value.length() <= maxChars ? value : value.substring(0, maxChars);
    }

    private static void putIfPresent(Map<String, Object> map, String key, Object value) {
        if (value != null) {
            map.put(key, value);
        }
    }

    private final class ReplayContext implements EventReplaySink {
        private final long gen;
        private final SubscribeRequest request;
        private final AtomicBoolean cancelled = new AtomicBoolean();
        private long lastSequence;

        private ReplayContext(long gen, SubscribeRequest request) {
            this.gen = gen;
            this.request = request;
            this.lastSequence = request.sinceSeq();
        }

        private void cancel() {
            cancelled.set(true);
        }

        @Override
        public boolean isCancelled() {
            if (cancelled.get() || closing || gen != generation
                    || state != NodeState.ESTABLISHED) {
                return true;
            }
            String conn = connectionId;
            return conn == null || !conn.equals(request.connectionId())
                    || epoch != request.epoch();
        }

        @Override
        public synchronized boolean send(StreamEvent event) {
            if (isCancelled()) {
                return false;
            }
            if (event == null) {
                throw new IllegalArgumentException("event must not be null");
            }
            if (!request.streamId().equals(event.streamId())) {
                throw new IllegalArgumentException(
                        "event streamId must match subscription streamId");
            }
            if (event.sequence() <= lastSequence) {
                throw new IllegalArgumentException(
                        "event sequence must be greater than sinceSeq and increase within replay");
            }
            Map<String, Object> frame = eventFrame(event, request.connectionId(), request.epoch());
            ensureFrameFits(frame, "event frame");
            if (isCancelled()) {
                return false;
            }
            if (!sendSessionFrame(gen, request.connectionId(), request.epoch(), frame)) {
                return false;
            }
            lastSequence = event.sequence();
            return true;
        }
    }

    private final class Listener implements WebSocketTransport.Listener {
        private final long gen;

        private Listener(long gen) {
            this.gen = gen;
        }

        @Override
        public void onOpen() {
            handleOpen(gen);
        }

        @Override
        public void onText(String message) {
            handleText(gen, message);
        }

        @Override
        public void onClose(int code, String reason) {
            handleClose(gen, code, reason);
        }

        @Override
        public void onError(Throwable error) {
            log.debug("gateway transport error agentId={}: {}",
                    profile.agentId(), error == null ? "unknown" : error.getClass().getSimpleName());
            failConnection(gen, 1011, "TRANSPORT_ERROR");
        }
    }

    private record PendingEventKey(String streamId, String eventId) {
    }

    private static final class PendingEvent {
        private final StreamEvent event;
        private long sentGeneration;

        private PendingEvent(StreamEvent event) {
            this.event = event;
        }
    }

    private record CachedResult(Map<String, Object> result, String errorCode,
                                String errorMessage, String resultId, long createdNanos,
                                long sizeBytes) {
    }

    private static final class PendingInvoke {
        private final String correlationId;
        private final String targetAgentId;
        private final String operation;
        private final String idempotencyKey;
        private final CompletableFuture<CommandOutcome> future;
        private volatile String commandId;
        private volatile ScheduledFuture<?> timeoutTask;

        private PendingInvoke(String correlationId, String targetAgentId, String operation,
                              String idempotencyKey,
                              CompletableFuture<CommandOutcome> future) {
            this.correlationId = correlationId;
            this.targetAgentId = targetAgentId;
            this.operation = operation;
            this.idempotencyKey = idempotencyKey;
            this.future = future;
        }
    }

    public static final class Builder {
        private URI gatewayUrl;
        private CredentialProvider credential;
        private AgentProfile profile;
        private CatalogHandler catalogHandler = CatalogHandler.empty();
        private CommandHandler commandHandler;
        private WebSocketTransport transport;
        private Duration baseReconnectDelay = DEFAULT_BASE_RECONNECT;
        private Duration maxReconnectDelay = DEFAULT_MAX_RECONNECT;
        private Duration handshakeTimeout = DEFAULT_HANDSHAKE_TIMEOUT;
        private Duration invokeTimeout = DEFAULT_INVOKE_TIMEOUT;
        private boolean jitter = true;
        private int maxBufferedEvents = DEFAULT_MAX_BUFFERED_EVENTS;
        private ValidationMode validationMode = ValidationMode.PROTOCOL;
        private EventErrorHandler eventErrorHandler;
        private EventReplayHandler eventReplayHandler;

        private Builder() {
        }

        public Builder gatewayUrl(URI gatewayUrl) {
            Objects.requireNonNull(gatewayUrl, "gatewayUrl");
            String scheme = gatewayUrl.getScheme() == null
                    ? "" : gatewayUrl.getScheme().toLowerCase(Locale.ROOT);
            if (!"ws".equals(scheme) && !"wss".equals(scheme)) {
                throw new IllegalArgumentException("gatewayUrl must use ws:// or wss://");
            }
            if (gatewayUrl.getHost() == null || gatewayUrl.getHost().isBlank()) {
                throw new IllegalArgumentException("gatewayUrl must include a host");
            }
            if ("ws".equals(scheme) && !isLoopback(gatewayUrl.getHost())) {
                throw new IllegalArgumentException("non-loopback gatewayUrl must use wss://");
            }
            if (gatewayUrl.getRawUserInfo() != null || gatewayUrl.getRawQuery() != null
                    || gatewayUrl.getRawFragment() != null) {
                throw new IllegalArgumentException(
                        "gatewayUrl must not contain user info, query or fragment");
            }
            if (gatewayUrl.getPath() == null || gatewayUrl.getPath().isBlank()
                    || "/".equals(gatewayUrl.getPath())) {
                try {
                    gatewayUrl = new URI(gatewayUrl.getScheme(), null, gatewayUrl.getHost(),
                            gatewayUrl.getPort(), "/ws/agent-gateway", null, null);
                } catch (Exception invalid) {
                    throw new IllegalArgumentException("invalid gatewayUrl", invalid);
                }
            }
            this.gatewayUrl = gatewayUrl;
            return this;
        }

        public Builder gatewayUrl(String gatewayUrl) {
            if (gatewayUrl == null || gatewayUrl.isBlank()) {
                throw new IllegalArgumentException("gatewayUrl must not be blank");
            }
            return gatewayUrl(URI.create(gatewayUrl.trim()));
        }

        public Builder credential(CredentialProvider credential) {
            this.credential = credential;
            return this;
        }

        public Builder profile(AgentProfile profile) {
            this.profile = profile;
            return this;
        }

        public Builder catalogHandler(CatalogHandler catalogHandler) {
            this.catalogHandler = catalogHandler;
            return this;
        }

        public Builder commandHandler(CommandHandler commandHandler) {
            this.commandHandler = commandHandler;
            return this;
        }

        public Builder transport(WebSocketTransport transport) {
            this.transport = transport;
            return this;
        }

        public Builder reconnect(Duration baseDelay, Duration maxDelay, boolean jitter) {
            if (baseDelay == null || baseDelay.isNegative() || baseDelay.isZero()) {
                throw new IllegalArgumentException("baseDelay must be positive");
            }
            if (maxDelay == null || maxDelay.isNegative() || maxDelay.isZero()) {
                throw new IllegalArgumentException("maxDelay must be positive");
            }
            if (maxDelay.compareTo(baseDelay) < 0) {
                throw new IllegalArgumentException("maxDelay must be >= baseDelay");
            }
            this.baseReconnectDelay = baseDelay;
            this.maxReconnectDelay = maxDelay;
            this.jitter = jitter;
            return this;
        }

        public Builder handshakeTimeout(Duration handshakeTimeout) {
            if (handshakeTimeout == null || handshakeTimeout.isNegative()
                    || handshakeTimeout.isZero()) {
                throw new IllegalArgumentException("handshakeTimeout must be positive");
            }
            this.handshakeTimeout = handshakeTimeout;
            return this;
        }

        public Builder invokeTimeout(Duration invokeTimeout) {
            if (invokeTimeout == null || invokeTimeout.isNegative() || invokeTimeout.isZero()) {
                throw new IllegalArgumentException("invokeTimeout must be positive");
            }
            this.invokeTimeout = invokeTimeout;
            return this;
        }

        public Builder maxBufferedEvents(int maxBufferedEvents) {
            if (maxBufferedEvents < 1) {
                throw new IllegalArgumentException("maxBufferedEvents must be positive");
            }
            this.maxBufferedEvents = maxBufferedEvents;
            return this;
        }

        public Builder eventErrorHandler(EventErrorHandler eventErrorHandler) {
            this.eventErrorHandler = eventErrorHandler;
            return this;
        }

        /**
         * Configures application-managed replay for Gateway {@code subscribe} frames.
         * When set, the default in-memory buffer replay is replaced; pass {@code null}
         * to restore it.
         */
        public Builder eventReplayHandler(EventReplayHandler eventReplayHandler) {
            this.eventReplayHandler = eventReplayHandler;
            return this;
        }

        /**
         * Sets local validation strictness for the Agent profile and catalog
         * responses. Defaults to {@link ValidationMode#PROTOCOL}.
         */
        public Builder validationMode(ValidationMode validationMode) {
            this.validationMode = Objects.requireNonNull(validationMode, "validationMode");
            return this;
        }

        public LatticeNode build() {
            if (gatewayUrl == null) {
                throw new IllegalStateException("gatewayUrl is required");
            }
            if (credential == null) {
                throw new IllegalStateException("credential is required");
            }
            if (profile == null) {
                throw new IllegalStateException("profile is required");
            }
            LatticeValidator.validateProfile(profile, validationMode);
            validateHelloFrame(profile);
            return new LatticeNode(this);
        }

        private static boolean isLoopback(String host) {
            return UriSafety.isLoopbackHost(host);
        }
    }
}
