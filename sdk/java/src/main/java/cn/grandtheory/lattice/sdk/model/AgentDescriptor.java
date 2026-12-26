package cn.grandtheory.lattice.sdk.model;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** Directory descriptor returned by L0/L1 discovery endpoints. */
public record AgentDescriptor(
        String agentId,
        String agentType,
        String runtimeRef,
        String displayName,
        String description,
        String instructions,
        String protocolVersion,
        String catalogVersion,
        Map<String, Object> capabilitySummary,
        boolean listed,
        String health,
        Instant registeredAt,
        Instant updatedAt,
        Instant revokedAt,
        Map<String, Object> metadata) {

    public AgentDescriptor {
        capabilitySummary = capabilitySummary == null
                ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(capabilitySummary));
        metadata = metadata == null
                ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(metadata));
    }
}
