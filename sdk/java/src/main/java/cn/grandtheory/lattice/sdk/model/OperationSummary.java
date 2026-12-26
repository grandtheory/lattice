package cn.grandtheory.lattice.sdk.model;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Compact L2 operation summary returned by {@code GET /agents/{id}/help}. */
public record OperationSummary(
        String name,
        String version,
        String description,
        String sideEffect,
        List<String> requiredActions,
        boolean idempotent,
        Map<String, Object> metadata) {

    public OperationSummary {
        requiredActions = requiredActions == null ? List.of() : List.copyOf(requiredActions);
        metadata = metadata == null
                ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(metadata));
    }
}
