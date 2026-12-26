package cn.grandtheory.lattice.sdk.model;

/** Optional filters for {@code GET /api/v1/topology}. */
public final class TopologyQuery {

    private final String agentType;
    private final String health;
    private final String agentId;

    private TopologyQuery(Builder builder) {
        this.agentType = blankToNull(builder.agentType);
        this.health = blankToNull(builder.health);
        this.agentId = blankToNull(builder.agentId);
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static TopologyQuery none() {
        return builder().build();
    }

    public String agentType() {
        return agentType;
    }

    public String health() {
        return health;
    }

    public String agentId() {
        return agentId;
    }

    public static final class Builder {
        private String agentType;
        private String health;
        private String agentId;

        private Builder() {
        }

        public Builder agentType(String agentType) {
            this.agentType = agentType;
            return this;
        }

        public Builder health(String health) {
            this.health = health;
            return this;
        }

        public Builder agentId(String agentId) {
            this.agentId = agentId;
            return this;
        }

        public TopologyQuery build() {
            return new TopologyQuery(this);
        }
    }
}
