package cn.grandtheory.lattice.server.service.adapter.gateway;

import cn.grandtheory.lattice.server.service.application.port.AgentTransport;
import cn.grandtheory.lattice.server.service.domain.CommandFrame;
import cn.grandtheory.lattice.server.service.domain.NetworkErrorCode;
import cn.grandtheory.lattice.server.service.domain.NetworkException;
import cn.grandtheory.lattice.server.service.domain.ResultNotice;
import cn.grandtheory.lattice.server.service.domain.RouteTarget;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public final class GatewayAgentTransport implements AgentTransport {
    private final ConnectionHub hub;

    public GatewayAgentTransport(ConnectionHub hub) {
        this.hub = hub;
    }

    @Override
    public Optional<RouteTarget> resolve(String agentId) {
        return hub.byAgent(agentId)
                .map(session -> new RouteTarget(session.connectionId(), session.epoch()));
    }

    @Override
    public void send(CommandFrame frame, RouteTarget target) {
        GatewaySession session = hub.byConnection(target.connectionId())
                .filter(current -> current.epoch() == target.epoch())
                .filter(current -> hub.isCurrent(target.connectionId(), target.epoch()))
                .orElseThrow(() -> new NetworkException(NetworkErrorCode.UNAVAILABLE,
                        "target connection is no longer active"));
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("v", 1);
        payload.put("type", "command");
        payload.put("commandId", frame.commandId());
        putIfPresent(payload, "correlationId", frame.correlationId());
        putIfPresent(payload, "idempotencyKey", frame.idempotencyKey());
        putIfPresent(payload, "sourceRef", frame.sourceRef());
        putIfPresent(payload, "sourceAgentId", frame.sourceAgentId());
        payload.put("targetAgentId", frame.targetAgentId());
        payload.put("operation", frame.operation());
        payload.put("args", frame.args());
        payload.put("headers", frame.headers());
        if (frame.deadlineAt() != null) {
            payload.put("deadlineAt", frame.deadlineAt().toString());
        }
        payload.put("connectionId", session.connectionId());
        payload.put("epoch", session.epoch());
        if (GatewayFrameCodec.write(payload).getBytes(StandardCharsets.UTF_8).length
                > GatewayFrameCodec.MAX_FRAME_BYTES) {
            throw new NetworkException(NetworkErrorCode.VALIDATION,
                    "command frame exceeds max frame size");
        }
        try {
            session.send(payload);
        } catch (IOException exception) {
            throw new NetworkException(NetworkErrorCode.UNAVAILABLE, "target connection write failed");
        }
    }

    @Override
    public void deliverResultToSource(String sourceAgentId, ResultNotice notice) {
        hub.byAgent(sourceAgentId).ifPresent(session -> {
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("v", 1);
            payload.put("type", "command.result");
            putIfPresent(payload, "resultId", notice.resultId());
            if (notice.commandIds().size() == 1) {
                payload.put("commandId", notice.commandIds().get(0));
            }
            if (!notice.commandIds().isEmpty()) {
                payload.put("commandIds", List.copyOf(notice.commandIds()));
            }
            putIfPresent(payload, "correlationId", notice.correlationId());
            payload.put("result", notice.result());
            if (notice.errorCode() != null) {
                Map<String, Object> error = new LinkedHashMap<>();
                error.put("code", notice.errorCode());
                error.put("message", notice.errorMessage() == null ? notice.errorCode() : notice.errorMessage());
                payload.put("error", error);
            }
            payload.put("connectionId", session.connectionId());
            payload.put("epoch", session.epoch());
            for (Map<String, Object> frame : fitResultFrames(payload)) {
                try {
                    session.send(frame);
                } catch (Exception ignored) {
                    // source may be offline or reconnecting; command metadata is already updated
                }
            }
        });
    }

    /**
     * Produces one or more command.result frames that fit the Gateway limit.
     * Optional oversized metadata (resultId/correlationId) is dropped before the
     * result is downgraded. If the result itself cannot fit, the result is replaced
     * with a small E_VALIDATION error and commandIds are split across frames so every
     * frame keeps at least one routing reference.
     */
    static List<Map<String, Object>> fitResultFrames(Map<String, Object> payload) {
        if (resultFrameFits(payload)) {
            return List.of(payload);
        }
        Map<String, Object> base = new LinkedHashMap<>(payload);
        if (base.remove("resultId") != null && resultFrameFits(base)) {
            return List.of(base);
        }
        if (base.remove("correlationId") != null && resultFrameFits(base)) {
            return List.of(base);
        }
        List<String> commandIds = commandIds(payload);
        Map<String, Object> minimal = new LinkedHashMap<>(base);
        minimal.remove("commandId");
        minimal.remove("commandIds");
        if (minimal.containsKey("correlationId") && !resultFrameFits(minimal)) {
            minimal.remove("correlationId");
        }
        if (!resultFrameFits(minimal)) {
            minimal.put("result", Map.of());
            Map<String, Object> error = new LinkedHashMap<>();
            error.put("code", NetworkErrorCode.VALIDATION.wire());
            error.put("message", "command result exceeds max frame size");
            minimal.put("error", error);
            if (!resultFrameFits(minimal)) {
                minimal.remove("correlationId");
            }
        }
        if (commandIds.isEmpty()) {
            return List.of(minimal);
        }
        List<Map<String, Object>> frames = new ArrayList<>();
        int index = 0;
        while (index < commandIds.size()) {
            int low = index;
            int high = commandIds.size();
            int best = index;
            while (low < high) {
                int mid = low + (high - low + 1) / 2;
                Map<String, Object> candidate = new LinkedHashMap<>(minimal);
                candidate.put("commandIds", new ArrayList<>(commandIds.subList(index, mid)));
                if (resultFrameFits(candidate)) {
                    best = mid;
                    low = mid;
                } else {
                    high = mid - 1;
                }
            }
            if (best <= index) {
                // Even one commandId does not fit; skip it to keep the frame bounded.
                index++;
                continue;
            }
            List<String> chunk = new ArrayList<>(commandIds.subList(index, best));
            Map<String, Object> frame = new LinkedHashMap<>(minimal);
            if (chunk.size() == 1) {
                frame.put("commandId", chunk.get(0));
                frame.put("commandIds", List.of(chunk.get(0)));
            } else {
                frame.put("commandIds", chunk);
            }
            frames.add(frame);
            index = best;
        }
        return frames.isEmpty() ? List.of(minimal) : frames;
    }

    private static List<String> commandIds(Map<String, Object> payload) {
        List<String> ids = new ArrayList<>();
        Object rawList = payload.get("commandIds");
        if (rawList instanceof List<?> list) {
            for (Object item : list) {
                if (item instanceof String text && !text.isBlank()) {
                    ids.add(text);
                }
            }
        }
        if (ids.isEmpty() && payload.get("commandId") instanceof String single && !single.isBlank()) {
            ids.add(single);
        }
        return ids;
    }

    private static boolean resultFrameFits(Map<String, Object> payload) {
        return GatewayFrameCodec.write(payload).getBytes(StandardCharsets.UTF_8).length
                <= GatewayFrameCodec.MAX_FRAME_BYTES;
    }

    private static void putIfPresent(Map<String, Object> map, String key, Object value) {
        if (value != null) {
            map.put(key, value);
        }
    }
}
