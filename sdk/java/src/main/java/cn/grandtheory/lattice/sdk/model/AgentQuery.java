package cn.grandtheory.lattice.sdk.model;

/** Filter for L0 directory discovery. All fields are optional. */
public final class AgentQuery {

    private final String agentType;
    private final String capability;
    private final String health;
    private final String cursor;
    private final Integer limit;

    private AgentQuery(Builder builder) {
        this.agentType = blankToNull(builder.agentType);
        this.capability = blankToNull(builder.capability);
        this.health = blankToNull(builder.health);
        this.cursor = blankToNull(builder.cursor);
        this.limit = builder.limit == null
                ? null : Math.max(1, Math.min(builder.limit, 200));
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static AgentQuery none() {
        return builder().build();
    }

    public String agentType() {
        return agentType;
    }

    public String capability() {
        return capability;
    }

    public String health() {
        return health;
    }

    public String cursor() {
        return cursor;
    }

    public Integer limit() {
        return limit;
    }

    public static final class Builder {
        private String agentType;
        private String capability;
        private String health;
        private String cursor;
        private Integer limit;

        private Builder() {
        }

        public Builder agentType(String agentType) {
            this.agentType = agentType;
            return this;
        }

        public Builder capability(String capability) {
            this.capability = capability;
            return this;
        }

        public Builder health(String health) {
            this.health = health;
            return this;
        }

        public Builder cursor(String cursor) {
            this.cursor = cursor;
            return this;
        }

        public Builder limit(Integer limit) {
            this.limit = limit;
            return this;
        }

        public AgentQuery build() {
            return new AgentQuery(this);
        }
    }
}
