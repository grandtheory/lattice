package cn.grandtheory.lattice.sdk.model;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** Event record returned by the event history/snapshot/SSE APIs. */
public record AgentEvent(
        String eventId,
        String streamId,
        long sequence,
        String commandId,
        String correlationId,
        Map<String, Object> payload,
        Instant receivedAt) {

    public AgentEvent {
        payload = payload == null
                ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(payload));
    }
}
