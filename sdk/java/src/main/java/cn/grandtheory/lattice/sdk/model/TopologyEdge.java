package cn.grandtheory.lattice.sdk.model;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** Edge in the Lattice topology graph. */
public record TopologyEdge(
        String edgeId,
        String edgeType,
        String fromAgentId,
        String toAgentId,
        Map<String, Object> attributes) {

    public TopologyEdge {
        attributes = attributes == null
                ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(attributes));
    }
}
