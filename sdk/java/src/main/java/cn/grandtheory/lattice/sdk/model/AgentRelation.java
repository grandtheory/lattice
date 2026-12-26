package cn.grandtheory.lattice.sdk.model;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** Topology relation between two Agent instances. */
public record AgentRelation(
        String relationId,
        RelationType relationType,
        String fromAgentId,
        String toAgentId,
        RelationStatus status,
        Map<String, Object> attributes,
        Instant createdAt,
        Instant updatedAt,
        Instant revokedAt) {

    public AgentRelation {
        attributes = attributes == null
                ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(attributes));
    }

    public boolean active() {
        return status == RelationStatus.ACTIVE;
    }
}
