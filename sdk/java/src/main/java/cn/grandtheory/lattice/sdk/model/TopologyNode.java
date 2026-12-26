package cn.grandtheory.lattice.sdk.model;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** Node in the Lattice topology graph. */
public record TopologyNode(
        String agentId,
        String agentType,
        String runtimeRef,
        Map<String, Object> metadata,
        String displayName,
        String health,
        boolean listed,
        Instant registeredAt) {

    public TopologyNode {
        metadata = metadata == null
                ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(metadata));
    }
}
