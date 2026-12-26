package cn.grandtheory.lattice.sdk.node;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** A generic {@code command} frame routed to this node by the Gateway. */
public record NodeCommandRequest(
        String commandId,
        String correlationId,
        String idempotencyKey,
        String sourceRef,
        String sourceAgentId,
        String targetAgentId,
        String operation,
        Map<String, Object> args,
        Map<String, Object> headers,
        Instant deadlineAt) {

    public NodeCommandRequest {
        args = args == null
                ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(args));
        headers = headers == null
                ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(headers));
    }
}
