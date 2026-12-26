package cn.grandtheory.lattice.sdk.node;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** Event published by a node on a stream. */
public record StreamEvent(
        String eventId,
        String streamId,
        long sequence,
        Map<String, Object> payload,
        String commandId,
        String correlationId) {

    public StreamEvent {
        payload = payload == null
                ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(payload));
        eventId = eventId == null ? null : eventId.trim();
        streamId = streamId == null ? null : streamId.trim();
        commandId = blankToNull(commandId);
        correlationId = blankToNull(correlationId);
        if (eventId == null || eventId.isBlank()) {
            throw new IllegalArgumentException("eventId must not be blank");
        }
        if (streamId == null || streamId.isBlank()) {
            throw new IllegalArgumentException("streamId must not be blank");
        }
        if (sequence <= 0) {
            throw new IllegalArgumentException("sequence must be positive");
        }
    }

    private static String blankToNull(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    public static StreamEvent of(String eventId, String streamId, long sequence,
                                 Map<String, Object> payload) {
        return new StreamEvent(eventId, streamId, sequence, payload, null, null);
    }
}
