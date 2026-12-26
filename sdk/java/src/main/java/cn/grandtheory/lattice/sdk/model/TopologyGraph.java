package cn.grandtheory.lattice.sdk.model;

import java.time.Instant;
import java.util.List;

/** Snapshot returned by {@code GET /api/v1/topology}. */
public record TopologyGraph(Instant generatedAt, List<TopologyNode> nodes, List<TopologyEdge> edges) {

    public TopologyGraph {
        nodes = nodes == null ? List.of() : List.copyOf(nodes);
        edges = edges == null ? List.of() : List.copyOf(edges);
    }
}
