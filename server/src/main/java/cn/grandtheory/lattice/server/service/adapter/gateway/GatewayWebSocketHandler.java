package cn.grandtheory.lattice.server.service.adapter.gateway;

import cn.grandtheory.lattice.server.service.application.AuditService;
import cn.grandtheory.lattice.server.service.application.CommandService;
import cn.grandtheory.lattice.server.service.application.ConnectionService;
import cn.grandtheory.lattice.server.service.application.CredentialService;
import cn.grandtheory.lattice.server.service.application.DirectoryService;
import cn.grandtheory.lattice.server.service.application.EventService;
import cn.grandtheory.lattice.server.service.domain.AgentCommand;
import cn.grandtheory.lattice.server.service.domain.AgentInstance;
import cn.grandtheory.lattice.server.service.domain.AuditDecision;
import cn.grandtheory.lattice.server.service.domain.CommandRequest;
import cn.grandtheory.lattice.server.service.domain.CommandResult;
import cn.grandtheory.lattice.server.service.domain.NetworkErrorCode;
import cn.grandtheory.lattice.server.service.domain.NetworkException;
import cn.grandtheory.lattice.server.service.domain.ResultNotice;
import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

public final class GatewayWebSocketHandler extends TextWebSocketHandler {
    private static final Logger log = LoggerFactory.getLogger(GatewayWebSocketHandler.class);
    public static final String SUPPORTED_PROTOCOL = "v1";

    private final ConnectionHub hub;
    private final ConnectionService connections;
    private final CommandService commands;
    private final DirectoryService directory;
    private final CredentialService credentials;
    private final EventService events;
    private final GatewayOperationCatalog operationCatalog;
    private final AuditService audit;
    private final String gatewayId;
    private final long heartbeatIntervalMs;
    private final long heartbeatTimeoutMs;
    private final Clock clock;
    private static final ThreadLocal<String> CURRENT_FRAME_TYPE = new ThreadLocal<>();
    private static final ThreadLocal<Map<String, Object>> CURRENT_FRAME = new ThreadLocal<>();
    private final Object[] helloLocks = new Object[64];

    public GatewayWebSocketHandler(ConnectionHub hub, ConnectionService connections, CommandService commands,
                                   DirectoryService directory, CredentialService credentials, EventService events,
                                   GatewayOperationCatalog operationCatalog, AuditService audit, String gatewayId,
                                   long heartbeatIntervalMs, long heartbeatTimeoutMs, Clock clock) {
        this.hub = hub;
        this.connections = connections;
        this.commands = commands;
        this.directory = directory;
        this.credentials = credentials;
        this.events = events;
        this.operationCatalog = operationCatalog;
        this.audit = audit;
        this.gatewayId = gatewayId;
        this.heartbeatIntervalMs = heartbeatIntervalMs;
        this.heartbeatTimeoutMs = heartbeatTimeoutMs;
        this.clock = clock;
        for (int i = 0; i < helloLocks.length; i++) {
            helloLocks[i] = new Object();
        }
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession socket) {
        Object agentId = socket.getAttributes().get(GatewayHandshakeInterceptor.ATTR_AGENT_ID);
        Object credentialId = socket.getAttributes().get(GatewayHandshakeInterceptor.ATTR_CREDENTIAL_ID);
        if (!(agentId instanceof String id) || !(credentialId instanceof String credId)) {
            closeSocket(socket, 4401, "UNAUTHORIZED");
            return;
        }
        hub.attach(socket, id, credId, gatewayId);
    }

    @Override
    protected void handleTextMessage(WebSocketSession socket, TextMessage message) {
        GatewaySession session = hub.bySocketId(socket.getId()).orElse(null);
        if (session == null) {
            closeSocket(socket, 1011, "SESSION_NOT_FOUND");
            return;
        }
        Map<String, Object> frame;
        try {
            frame = GatewayFrameCodec.parse(message.getPayload());
        } catch (IllegalArgumentException exception) {
            sendError(session, NetworkErrorCode.VALIDATION, "invalid json frame", null, null);
            return;
        }
        Long version = GatewayFrameCodec.longValue(frame, "v");
        if (version == null) {
            sendError(session, NetworkErrorCode.VALIDATION, "v is required", null, null);
            return;
        }
        if (version != 1L) {
            sendError(session, NetworkErrorCode.UNSUPPORTED, "unsupported protocol major", null, null);
            close(session, 4400, "UNSUPPORTED_PROTOCOL");
            return;
        }
        String type = GatewayFrameCodec.text(frame, "type");
        if (type == null) {
            sendError(session, NetworkErrorCode.VALIDATION, "type is required", null, null);
            return;
        }
        CURRENT_FRAME_TYPE.set(type);
        CURRENT_FRAME.set(frame);
        try {
            switch (type) {
                case "hello" -> handleHello(session, frame);
                case "heartbeat" -> handleHeartbeat(session, frame);
                case "command.request" -> handleCommandRequest(session, frame);
                case "ack" -> handleAck(session, frame);
                case "result" -> handleResult(session, frame);
                case "event" -> handleEvent(session, frame);
                case "catalog.response" -> handleCatalogResponse(session, frame);
                case "error" -> handleAgentError(session, frame);
                default -> sendError(session, NetworkErrorCode.UNSUPPORTED, "unsupported frame type: " + type,
                        GatewayFrameCodec.text(frame, "correlationId"), GatewayFrameCodec.text(frame, "commandId"));
            }
        } catch (NetworkException exception) {
            sendError(session, exception.code(), exception.getMessage(), GatewayFrameCodec.text(frame, "correlationId"),
                    GatewayFrameCodec.text(frame, "commandId"));
        } catch (IllegalArgumentException exception) {
            sendError(session, NetworkErrorCode.VALIDATION, exception.getMessage(),
                    GatewayFrameCodec.text(frame, "correlationId"), GatewayFrameCodec.text(frame, "commandId"));
        } catch (RuntimeException exception) {
            log.warn("gateway frame handling failed: type={}", type, exception);
            sendError(session, NetworkErrorCode.INTERNAL, "frame handling failed",
                    GatewayFrameCodec.text(frame, "correlationId"), GatewayFrameCodec.text(frame, "commandId"));
        } finally {
            CURRENT_FRAME_TYPE.remove();
            CURRENT_FRAME.remove();
        }
    }

    private void handleHello(GatewaySession session, Map<String, Object> frame) {
        String helloAgentId = GatewayFrameCodec.text(frame, "agentId");
        if (helloAgentId == null) {
            sendError(session, NetworkErrorCode.VALIDATION, "agentId is required for hello", null, null);
            return;
        }
        if (!helloAgentId.equals(session.agentId())) {
            sendError(session, NetworkErrorCode.UNAUTHORIZED, "hello agentId does not match credential", null, null);
            close(session, 4401, "UNAUTHORIZED");
            return;
        }
        String protocolVersion = GatewayFrameCodec.text(frame, "protocolVersion");
        if (protocolVersion == null) {
            protocolVersion = SUPPORTED_PROTOCOL;
        }
        if (!SUPPORTED_PROTOCOL.equals(protocolVersion)) {
            sendError(session, NetworkErrorCode.UNSUPPORTED, "unsupported protocolVersion", null, null);
            close(session, 4400, "UNSUPPORTED_PROTOCOL");
            return;
        }
        String agentId = session.agentId();
        Object lock = helloLocks[Math.floorMod(agentId.hashCode(), helloLocks.length)];
        synchronized (lock) {
            if (session.established()) {
                sendError(session, NetworkErrorCode.CONFLICT, "hello already completed", null, null);
                return;
            }
            try {
                // Validate opaque JSON fields and current identity before touching connection state.
                helloCapabilitySummary(frame);
                GatewayFrameCodec.map(frame, "metadata");
                DirectoryService.validateProfileFields(
                        profileText(frame, "description"),
                        profileText(frame, "instructions"));
                if (!credentials.isUsable(session.credentialId())
                        || directory.find(agentId).filter(AgentInstance::active).isEmpty()) {
                    close(session, 4401, "REVOKED");
                    return;
                }
                // Gateway ACTIVE is validated inside connections.open's transaction; an inactive
                // gateway surfaces as E_UNAVAILABLE (retryable), not credential revocation.
                var opened = connections.open(agentId, gatewayId, protocolVersion);
                hub.activate(session, opened.connectionId(), opened.epoch());
                // Revocation, credential rotation or gateway status changes may race with hello.
                if (!credentials.isUsable(session.credentialId())
                        || directory.find(agentId).filter(AgentInstance::active).isEmpty()) {
                    close(session, 4401, "REVOKED");
                    return;
                }
                // Gateway restart/offline cleanup may have closed the row after open() committed but
                // before activate()/hello.ack; never publish a session whose DB row is no longer current.
                if (!connections.isCurrent(agentId, opened.connectionId(), opened.epoch())) {
                    sendError(session, NetworkErrorCode.UNAVAILABLE,
                            "connection was closed during handshake", null, null);
                    close(session, 1013, "GATEWAY_NOT_ACTIVE");
                    return;
                }
                if (!connections.gatewayActive(gatewayId)) {
                    sendError(session, NetworkErrorCode.UNAVAILABLE, "gateway not active", null, null);
                    close(session, 1013, "GATEWAY_NOT_ACTIVE");
                    return;
                }
                updateDirectoryFromHello(agentId, frame);
                Map<String, Object> ack = new LinkedHashMap<>();
                ack.put("v", 1);
                ack.put("type", "hello.ack");
                ack.put("connectionId", opened.connectionId());
                ack.put("epoch", opened.epoch());
                ack.put("heartbeatIntervalMs", heartbeatIntervalMs);
                ack.put("heartbeatTimeoutMs", heartbeatTimeoutMs);
                ack.put("serverTime", Instant.now(clock).toString());
                ack.put("protocolVersion", protocolVersion);
                session.send(ack);
                hub.markReady(session);
                hub.resumeSubscriptions(session);
            } catch (IllegalArgumentException exception) {
                sendError(session, NetworkErrorCode.VALIDATION, exception.getMessage(), null, null);
            } catch (NetworkException exception) {
                sendError(session, exception.code(), exception.getMessage(), null, null);
                if (exception.code() == NetworkErrorCode.UNAUTHORIZED
                        || exception.code() == NetworkErrorCode.NOT_FOUND) {
                    close(session, 4401, "REVOKED");
                }
            } catch (Exception exception) {
                log.warn("hello failed for agent {}", agentId, exception);
                sendError(session, NetworkErrorCode.INTERNAL, "hello failed", null, null);
                close(session, 1011, "INTERNAL_ERROR");
            }
        }
    }

    private void updateDirectoryFromHello(String agentId, Map<String, Object> frame) {
        AgentInstance current = directory.getActive(agentId);
        String agentType = GatewayFrameCodec.text(frame, "agentType");
        String runtimeRef = GatewayFrameCodec.text(frame, "runtimeRef");
        String displayName = GatewayFrameCodec.text(frame, "displayName");
        String description = profileText(frame, "description");
        String instructions = profileText(frame, "instructions");
        String protocolVersion = GatewayFrameCodec.text(frame, "protocolVersion");
        String catalogVersion = GatewayFrameCodec.text(frame, "catalogVersion");
        Map<String, Object> capabilities = helloCapabilitySummary(frame);
        Map<String, Object> metadata = GatewayFrameCodec.map(frame, "metadata");
        boolean changed = differs(agentType, current.agentType())
                || differs(runtimeRef, current.runtimeRef())
                || differs(displayName, current.displayName())
                || differs(description, current.description())
                || differs(instructions, current.instructions())
                || differs(protocolVersion, current.protocolVersion())
                || differs(catalogVersion, current.catalogVersion())
                || (capabilities != null && !capabilities.equals(current.capabilitySummary()))
                || (metadata != null && !metadata.equals(current.metadata()));
        if (changed) {
            directory.updateHello(agentId, agentType, runtimeRef, displayName, description, instructions,
                    protocolVersion, catalogVersion, capabilities, metadata);
        }
    }

    private static boolean differs(String incoming, String current) {
        return incoming != null && !Objects.equals(incoming, current);
    }

    /**
     * Reads the canonical {@code capabilitySummary} hello field, falling back to the
     * legacy v42 {@code capabilities} name. If both are present they must match so
     * there is only one capability fact.
     */
    static Map<String, Object> helloCapabilitySummary(Map<String, Object> frame) {
        Map<String, Object> canonical = GatewayFrameCodec.map(frame, "capabilitySummary");
        Map<String, Object> legacy = GatewayFrameCodec.map(frame, "capabilities");
        if (canonical != null && legacy != null && !canonical.equals(legacy)) {
            throw new IllegalArgumentException(
                    "capabilitySummary and capabilities must match when both are present");
        }
        return canonical != null ? canonical : legacy;
    }

    private static String profileText(Map<String, Object> frame, String key) {
        String value = GatewayFrameCodec.rawText(frame, key);
        return value == null || value.isBlank() ? null : value;
    }

    private void handleHeartbeat(GatewaySession session, Map<String, Object> frame) {
        if (!requireActive(session, frame, false)) {
            return;
        }
        if (!hub.touch(session)) {
            sendError(session, NetworkErrorCode.CONFLICT, "connection is not current", null, null);
            return;
        }
        Map<String, Object> ack = new LinkedHashMap<>();
        ack.put("v", 1);
        ack.put("type", "heartbeat.ack");
        ack.put("connectionId", session.connectionId());
        ack.put("epoch", session.epoch());
        ack.put("serverTime", Instant.now(clock).toString());
        sendQuietly(session, ack);
    }

    private void handleCommandRequest(GatewaySession session, Map<String, Object> frame) {
        String correlationId = GatewayFrameCodec.text(frame, "correlationId");
        if (!requireActive(session, frame, true)) {
            return;
        }
        try {
            CommandRequest request = new CommandRequest(
                    GatewayFrameCodec.text(frame, "targetAgentId"),
                    GatewayFrameCodec.text(frame, "operation"),
                    GatewayFrameCodec.map(frame, "args"),
                    GatewayFrameCodec.map(frame, "headers"),
                    GatewayFrameCodec.text(frame, "idempotencyKey"),
                    correlationId,
                    GatewayFrameCodec.instantValue(frame, "deadlineAt"));
            String sourceAgentId = session.agentId();
            CommandResult result = commands.submitAsync(request, sourceAgentId, sourceAgentId, "WSS");
            Map<String, Object> accepted = new LinkedHashMap<>();
            accepted.put("v", 1);
            accepted.put("type", "command.accepted");
            accepted.put("commandId", result.commandId());
            if (result.correlationId() != null) {
                accepted.put("correlationId", result.correlationId());
            }
            accepted.put("status", "ACCEPTED");
            accepted.put("connectionId", session.connectionId());
            accepted.put("epoch", session.epoch());
            if (result.duplicate()) {
                accepted.put("duplicate", true);
            }
            sendQuietly(session, accepted);
            if (result.duplicate() && (result.status().terminal() || !result.result().isEmpty()
                    || result.resultRef() != null)) {
                Map<String, Object> replay = new LinkedHashMap<>();
                replay.put("v", 1);
                replay.put("type", "command.result");
                replay.put("commandId", result.commandId());
                if (result.correlationId() != null) {
                    replay.put("correlationId", result.correlationId());
                }
                if (result.resultRef() != null) {
                    replay.put("resultId", result.resultRef());
                }
                replay.put("result", result.result());
                if (result.errorCode() != null) {
                    Map<String, Object> error = new LinkedHashMap<>();
                    error.put("code", result.errorCode());
                    error.put("message", result.errorMessage() == null ? result.errorCode() : result.errorMessage());
                    error.put("retryable", false);
                    replay.put("error", error);
                }
                replay.put("connectionId", session.connectionId());
                replay.put("epoch", session.epoch());
                for (Map<String, Object> fittedFrame : GatewayAgentTransport.fitResultFrames(replay)) {
                    sendQuietly(session, fittedFrame);
                }
            }
        } catch (NetworkException exception) {
            audit.safeAppend("COMMAND_REJECT", AuditDecision.REJECTED, exception.getMessage(), session.agentId(),
                    session.agentId(), gatewayId, null, correlationId, "WSS", null, null,
                    Map.of("code", exception.code().wire()));
            Map<String, Object> rejected = new LinkedHashMap<>();
            rejected.put("v", 1);
            rejected.put("type", "command.accepted");
            if (correlationId != null) {
                rejected.put("correlationId", correlationId);
            }
            rejected.put("status", "REJECTED");
            rejected.put("error", errorMap(exception.code(), exception.getMessage()));
            rejected.put("connectionId", session.connectionId());
            rejected.put("epoch", session.epoch());
            sendQuietly(session, rejected);
        }
    }

    private void handleAgentError(GatewaySession session, Map<String, Object> frame) {
        if (session == null || !session.established()
                || !hub.isEstablishedCurrent(session.connectionId(), session.epoch())) {
            log.debug("ignoring agent error frame on inactive session");
            return;
        }
        String frameType = GatewayFrameCodec.text(frame, "frameType");
        if (frameType != null && !"command".equals(frameType)
                && !"command.request".equals(frameType)) {
            log.debug("ignoring non-command agent error frame frameType={}", frameType);
            return;
        }
        String connectionId = GatewayFrameCodec.text(frame, "connectionId");
        Long epoch = GatewayFrameCodec.longValue(frame, "epoch");
        if (connectionId == null || epoch == null
                || !connectionId.equals(session.connectionId()) || epoch != session.epoch()) {
            log.debug("ignoring agent error frame for missing or stale connection");
            return;
        }
        String commandId = GatewayFrameCodec.text(frame, "commandId");
        if (commandId == null) {
            log.debug("ignoring agent error frame without commandId");
            return;
        }
        String correlationId = GatewayFrameCodec.text(frame, "correlationId");
        String errorCode;
        String errorMessage;
        Object errorNode = frame.get("error");
        try {
            if (errorNode != null) {
                errorCode = errorCode(errorNode);
                errorMessage = errorMessage(errorNode);
            } else {
                String code = GatewayFrameCodec.text(frame, "code");
                errorCode = code == null ? "E_REJECTED" : code;
                errorMessage = GatewayFrameCodec.text(frame, "message");
            }
        } catch (IllegalArgumentException invalid) {
            log.debug("ignoring agent error frame with invalid error body commandId={}", commandId);
            return;
        }
        if (errorMessage == null || errorMessage.isBlank()) {
            errorMessage = errorCode;
        }
        try {
            commands.onResult(session.agentId(), session.connectionId(), session.epoch(),
                    new ResultNotice(null, List.of(commandId), correlationId, Map.of(),
                            errorCode, errorMessage));
            log.debug("agent command error recorded commandId={} code={}", commandId, errorCode);
        } catch (NetworkException exception) {
            log.debug("ignoring agent command error commandId={} code={}",
                    commandId, exception.code().wire());
        } catch (RuntimeException exception) {
            log.warn("agent command error handling failed commandId={}", commandId, exception);
        }
    }

    private void handleAck(GatewaySession session, Map<String, Object> frame) {
        if (!requireActive(session, frame, true)) {
            return;
        }
        String commandId = GatewayFrameCodec.text(frame, "commandId");
        if (commandId == null) {
            sendError(session, NetworkErrorCode.VALIDATION, "commandId is required", null, null);
            return;
        }
        Boolean accepted = GatewayFrameCodec.boolValue(frame, "accepted", null);
        if (accepted == null) {
            sendError(session, NetworkErrorCode.VALIDATION, "accepted is required", null, commandId);
            return;
        }
        if (accepted) {
            commands.onAck(session.agentId(), session.connectionId(), session.epoch(), commandId);
        } else {
            String correlationId = null;
            try {
                correlationId = commands.command(commandId).correlationId();
            } catch (RuntimeException ignored) {
                // onResult below reports the unknown command consistently
            }
            commands.onResult(session.agentId(), session.connectionId(), session.epoch(),
                    new ResultNotice(null, List.of(commandId), correlationId, Map.of(),
                            "E_REJECTED", "ack rejected"));
        }
    }

    private void handleResult(GatewaySession session, Map<String, Object> frame) {
        if (!requireActive(session, frame, true)) {
            return;
        }
        String correlationId = GatewayFrameCodec.text(frame, "correlationId");
        String commandId = GatewayFrameCodec.text(frame, "commandId");
        List<String> commandIds = CommandService.resolveCommandIds(commandId,
                GatewayFrameCodec.stringList(frame, "commandIds"));
        if (commandIds.isEmpty()) {
            sendError(session, NetworkErrorCode.VALIDATION, "result must reference at least one command",
                    correlationId, commandId);
            return;
        }
        String errorCode = frame.containsKey("error") && frame.get("error") != null
                ? errorCode(frame.get("error")) : null;
        String errorMessage = frame.containsKey("error") && frame.get("error") != null
                ? errorMessage(frame.get("error")) : null;
        ResultNotice notice = new ResultNotice(
                GatewayFrameCodec.text(frame, "resultId"),
                commandIds,
                correlationId,
                GatewayFrameCodec.map(frame, "result"),
                errorCode,
                errorMessage);
        List<AgentCommand> updated = commands.onResult(session.agentId(), session.connectionId(),
                session.epoch(), notice);
        if (updated.isEmpty()) {
            sendError(session, NetworkErrorCode.CONFLICT, "no referenced command routed to this connection",
                    correlationId, commandId);
        }
    }

    private void handleEvent(GatewaySession session, Map<String, Object> frame) {
        if (!requireActive(session, frame, true)) {
            return;
        }
        String eventId = GatewayFrameCodec.text(frame, "eventId");
        String streamId = GatewayFrameCodec.text(frame, "streamId");
        Long sequence = GatewayFrameCodec.longValue(frame, "sequence");
        if (eventId == null || streamId == null || sequence == null || sequence <= 0) {
            sendError(session, NetworkErrorCode.VALIDATION,
                    "eventId, streamId and a positive sequence are required",
                    GatewayFrameCodec.text(frame, "correlationId"), GatewayFrameCodec.text(frame, "commandId"));
            return;
        }
        events.publish(session.agentId(), eventId, streamId, sequence,
                GatewayFrameCodec.text(frame, "commandId"),
                GatewayFrameCodec.text(frame, "correlationId"),
                GatewayFrameCodec.map(frame, "payload"));
        Map<String, Object> ack = new LinkedHashMap<>();
        ack.put("v", 1);
        ack.put("type", "event_ack");
        ack.put("eventId", eventId);
        ack.put("streamId", streamId);
        ack.put("sequence", sequence);
        ack.put("connectionId", session.connectionId());
        ack.put("epoch", session.epoch());
        sendQuietly(session, ack);
    }

    private void handleCatalogResponse(GatewaySession session, Map<String, Object> frame) {
        if (!requireActive(session, frame, true)) {
            return;
        }
        String requestId = GatewayFrameCodec.text(frame, "requestId");
        if (requestId == null) {
            sendError(session, NetworkErrorCode.VALIDATION, "requestId is required", null, null);
            return;
        }
        if (!operationCatalog.complete(session.agentId(), session.connectionId(), session.epoch(),
                requestId, frame)) {
            sendError(session, NetworkErrorCode.CONFLICT, "unknown or stale catalog requestId",
                    null, null);
        }
    }

    private boolean requireActive(GatewaySession session, Map<String, Object> frame, boolean requireFields) {
        if (!session.established()) {
            sendError(session, NetworkErrorCode.UNAUTHORIZED, "hello required", null, null);
            return false;
        }
        if (!hub.isEstablishedCurrent(session.connectionId(), session.epoch())) {
            sendError(session, NetworkErrorCode.CONFLICT, "connection epoch is not current",
                    GatewayFrameCodec.text(frame, "correlationId"), GatewayFrameCodec.text(frame, "commandId"));
            return false;
        }
        String connectionId = GatewayFrameCodec.text(frame, "connectionId");
        Long epoch = GatewayFrameCodec.longValue(frame, "epoch");
        if (requireFields && (connectionId == null || epoch == null)) {
            sendError(session, NetworkErrorCode.VALIDATION, "connectionId and epoch are required",
                    GatewayFrameCodec.text(frame, "correlationId"), GatewayFrameCodec.text(frame, "commandId"));
            return false;
        }
        if ((connectionId != null && !connectionId.equals(session.connectionId()))
                || (epoch != null && epoch != session.epoch())) {
            sendError(session, NetworkErrorCode.CONFLICT, "connectionId/epoch mismatch",
                    GatewayFrameCodec.text(frame, "correlationId"), GatewayFrameCodec.text(frame, "commandId"));
            return false;
        }
        return true;
    }

    @Override
    public void afterConnectionClosed(WebSocketSession socket, CloseStatus status) {
        hub.bySocketId(socket.getId()).ifPresent(session -> {
            hub.remove(session);
            if (session.connectionId() != null) {
                closeConnectionOnce(session, reasonFor(session, status));
            }
        });
    }

    @Override
    public void handleTransportError(WebSocketSession socket, Throwable exception) {
        log.debug("gateway transport error: {}", exception.getMessage());
        hub.bySocketId(socket.getId()).ifPresent(session -> {
            hub.remove(session);
            if (session.connectionId() != null) {
                closeConnectionOnce(session, "RUNTIME_STOPPED");
            }
            session.close(1011, "TRANSPORT_ERROR");
        });
    }

    private void closeConnectionOnce(GatewaySession session, String reason) {
        if (!session.markCloseNotified()) {
            return;
        }
        try {
            connections.close(session.agentId(), gatewayId, session.connectionId(), session.epoch(), reason);
        } catch (RuntimeException exception) {
            log.warn("failed to close connection {}: {}", session.connectionId(), exception.getMessage());
        }
    }

    private static String reasonFor(GatewaySession session, CloseStatus status) {
        if (session.closeReason() != null) {
            return session.closeReason();
        }
        if (status == null) {
            return "RUNTIME_STOPPED";
        }
        return switch (status.getCode()) {
            case 4409 -> "SUPERSEDED";
            case 4401, 4403 -> "REVOKED";
            default -> "RUNTIME_STOPPED";
        };
    }

    private void close(GatewaySession session, int code, String reason) {
        if (session.connectionId() != null) {
            closeConnectionOnce(session, reason);
        }
        hub.remove(session);
        session.close(code, reason);
    }

    private static void closeSocket(WebSocketSession socket, int code, String reason) {
        try {
            if (socket.isOpen()) {
                socket.close(new CloseStatus(code, reason));
            }
        } catch (Exception ignored) {
            // best effort
        }
    }

    private void sendError(GatewaySession session, NetworkErrorCode code, String message,
                           String correlationId, String commandId) {
        audit.safeAppend("PROTOCOL_ERROR", AuditDecision.REJECTED, message, session.agentId(),
                session.agentId(), gatewayId, commandId, correlationId, "WSS", null, null,
                Map.of("code", code.wire()));
        Map<String, Object> error = new LinkedHashMap<>();
        error.put("v", 1);
        error.put("type", "error");
        error.put("code", code.wire());
        error.put("message", message == null ? code.wire() : message);
        error.put("retryable", code == NetworkErrorCode.UNAVAILABLE || code == NetworkErrorCode.UNKNOWN);
        String frameType = CURRENT_FRAME_TYPE.get();
        if (frameType != null) {
            error.put("frameType", frameType);
        }
        if ("event".equals(frameType)) {
            Map<String, Object> currentFrame = CURRENT_FRAME.get();
            if (currentFrame != null) {
                putTruncated(error, "eventId", GatewayFrameCodec.text(currentFrame, "eventId"));
                putTruncated(error, "streamId", GatewayFrameCodec.text(currentFrame, "streamId"));
            }
        }
        if (correlationId != null) {
            error.put("correlationId", correlationId);
        }
        if (commandId != null) {
            error.put("commandId", commandId);
        }
        if (session.connectionId() != null) {
            error.put("connectionId", session.connectionId());
            error.put("epoch", session.epoch());
        }
        sendQuietly(session, error);
    }

    private static void putTruncated(Map<String, Object> map, String key, String value) {
        if (value == null || value.isBlank()) {
            return;
        }
        map.put(key, value.length() <= 512 ? value : value.substring(0, 512));
    }

    private static Map<String, Object> errorMap(NetworkErrorCode code, String message) {
        Map<String, Object> error = new LinkedHashMap<>();
        error.put("code", code.wire());
        error.put("message", message == null ? code.wire() : message);
        error.put("retryable", code == NetworkErrorCode.UNAVAILABLE || code == NetworkErrorCode.UNKNOWN);
        return error;
    }

    private static String errorMessage(Object error) {
        if (error instanceof Map<?, ?> map) {
            Object message = map.get("message");
            return message == null ? null : String.valueOf(message);
        }
        return error == null ? null : String.valueOf(error);
    }

    private static String errorCode(Object error) {
        if (error == null) {
            return null;
        }
        if (error instanceof Map<?, ?> map) {
            Object code = map.get("code");
            String value = code == null ? null : String.valueOf(code).trim();
            return value == null || value.isEmpty() ? "E_REJECTED" : value;
        }
        if (error instanceof String string) {
            String value = string.trim();
            return value.isEmpty() ? "E_REJECTED" : value;
        }
        throw new IllegalArgumentException("error must be a JSON object or non-empty string");
    }

    private static void sendQuietly(GatewaySession session, Map<String, Object> frame) {
        try {
            session.send(frame);
        } catch (Exception exception) {
            log.debug("failed to send gateway frame: {}", exception.getMessage());
        }
    }
}
