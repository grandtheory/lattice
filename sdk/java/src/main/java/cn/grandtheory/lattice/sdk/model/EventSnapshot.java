package cn.grandtheory.lattice.sdk.model;

import java.util.List;

/** Response of {@code GET /api/v1/agents/{agentId}/snapshot}. */
public record EventSnapshot(String streamId, long latestEventSeq, List<AgentEvent> events) {

    public EventSnapshot {
        events = events == null ? List.of() : List.copyOf(events);
    }
}
