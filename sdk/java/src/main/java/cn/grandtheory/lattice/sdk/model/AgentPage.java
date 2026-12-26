package cn.grandtheory.lattice.sdk.model;

import java.util.List;

/** Paginated directory response. */
public record AgentPage(List<AgentDescriptor> items, String nextCursor) {

    public AgentPage {
        items = items == null ? List.of() : List.copyOf(items);
    }
}
