package cn.grandtheory.lattice.sdk.node;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Validated Gateway {@code subscribe} frame handed to an {@link EventReplayHandler}.
 * {@code sinceSeq} defaults to {@code 0} when the frame omits it; {@code raw} is a
 * deeply unmodifiable copy of the received frame (nested maps and lists included).
 */
public record SubscribeRequest(
        String subscriptionId,
        String streamId,
        long sinceSeq,
        String connectionId,
        long epoch,
        Map<String, Object> raw) {

    public SubscribeRequest {
        subscriptionId = requireText(subscriptionId, "subscriptionId");
        streamId = requireText(streamId, "streamId");
        connectionId = requireText(connectionId, "connectionId");
        if (sinceSeq < 0) {
            throw new IllegalArgumentException("sinceSeq must be non-negative");
        }
        if (epoch < 1) {
            throw new IllegalArgumentException("epoch must be positive");
        }
        raw = raw == null ? Map.of() : immutableMap(raw);
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value.trim();
    }

    private static Map<String, Object> immutableMap(Map<?, ?> source) {
        Map<String, Object> copy = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : source.entrySet()) {
            copy.put(String.valueOf(entry.getKey()), immutableValue(entry.getValue()));
        }
        return Collections.unmodifiableMap(copy);
    }

    private static Object immutableValue(Object value) {
        if (value instanceof Map<?, ?> map) {
            return immutableMap(map);
        }
        if (value instanceof List<?> list) {
            List<Object> copy = new ArrayList<>(list.size());
            for (Object item : list) {
                copy.add(immutableValue(item));
            }
            return Collections.unmodifiableList(copy);
        }
        return value;
    }
}
