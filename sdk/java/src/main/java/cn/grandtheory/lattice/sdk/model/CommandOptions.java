package cn.grandtheory.lattice.sdk.model;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** Optional fields for invoking a command through the caller API. */
public final class CommandOptions {

    private final Map<String, Object> headers;
    private final String idempotencyKey;
    private final String correlationId;
    private final Instant deadlineAt;

    private CommandOptions(Builder builder) {
        this.headers = builder.headers == null || builder.headers.isEmpty()
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(builder.headers));
        this.idempotencyKey = blankToNull(builder.idempotencyKey);
        this.correlationId = blankToNull(builder.correlationId);
        this.deadlineAt = builder.deadlineAt;
    }

    private static String blankToNull(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static CommandOptions none() {
        return builder().build();
    }

    public Map<String, Object> headers() {
        return headers;
    }

    public String idempotencyKey() {
        return idempotencyKey;
    }

    public String correlationId() {
        return correlationId;
    }

    public Instant deadlineAt() {
        return deadlineAt;
    }

    public static final class Builder {
        private Map<String, Object> headers;
        private String idempotencyKey;
        private String correlationId;
        private Instant deadlineAt;

        private Builder() {
        }

        public Builder headers(Map<String, Object> headers) {
            this.headers = headers;
            return this;
        }

        public Builder idempotencyKey(String idempotencyKey) {
            this.idempotencyKey = idempotencyKey;
            return this;
        }

        public Builder correlationId(String correlationId) {
            this.correlationId = correlationId;
            return this;
        }

        public Builder deadlineAt(Instant deadlineAt) {
            this.deadlineAt = deadlineAt;
            return this;
        }

        public CommandOptions build() {
            return new CommandOptions(this);
        }
    }
}
