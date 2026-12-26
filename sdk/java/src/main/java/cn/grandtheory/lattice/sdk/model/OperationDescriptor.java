package cn.grandtheory.lattice.sdk.model;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Full L2 operation contract for one operation (and used in Node catalog responses). */
public record OperationDescriptor(
        String name,
        String version,
        String description,
        Map<String, Object> inputSchema,
        Map<String, Object> outputSchema,
        String sideEffect,
        List<String> requiredActions,
        boolean idempotent,
        Long timeoutMs,
        List<String> errors,
        List<String> examples,
        Map<String, Object> metadata) {

    public static final Set<String> SIDE_EFFECTS = Set.of("READ", "WRITE", "EXECUTE");

    public OperationDescriptor {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("operation name must not be blank");
        }
        if (version != null && version.isBlank()) {
            throw new IllegalArgumentException("version must not be blank");
        }
        version = version == null ? "v1" : version;
        description = description == null ? "" : description;
        inputSchema = immutableMap(inputSchema);
        outputSchema = immutableMap(outputSchema);
        if (sideEffect != null && !SIDE_EFFECTS.contains(sideEffect)) {
            throw new IllegalArgumentException(
                    "sideEffect must be READ, WRITE, or EXECUTE");
        }
        requiredActions = stringList(requiredActions, "requiredActions", true);
        if (timeoutMs != null && timeoutMs <= 0) {
            throw new IllegalArgumentException("timeoutMs must be positive");
        }
        errors = stringList(errors, "errors", false);
        examples = stringList(examples, "examples", false);
        metadata = immutableMap(metadata);
    }

    private static Map<String, Object> immutableMap(Map<String, Object> source) {
        if (source == null || source.isEmpty()) {
            return Map.of();
        }
        return Collections.unmodifiableMap(new LinkedHashMap<>(source));
    }

    private static List<String> stringList(List<String> values, String field, boolean nonBlank) {
        if (values == null) {
            return List.of();
        }
        List<String> copy = new ArrayList<>(values.size());
        for (String value : values) {
            if (value == null || (nonBlank && value.isBlank())) {
                throw new IllegalArgumentException(field + " entries must be "
                        + (nonBlank ? "non-blank " : "") + "strings");
            }
            copy.add(value);
        }
        return List.copyOf(copy);
    }

    public static Builder builder(String name) {
        return new Builder(name);
    }

    public static final class Builder {
        private final String name;
        private String version = "v1";
        private String description = "";
        private Map<String, Object> inputSchema = Map.of();
        private Map<String, Object> outputSchema = Map.of();
        private String sideEffect;
        private List<String> requiredActions = List.of();
        private boolean idempotent;
        private Long timeoutMs;
        private List<String> errors = List.of();
        private List<String> examples = List.of();
        private Map<String, Object> metadata = Map.of();

        private Builder(String name) {
            this.name = name;
        }

        public Builder version(String version) {
            this.version = version;
            return this;
        }

        public Builder description(String description) {
            this.description = description;
            return this;
        }

        public Builder inputSchema(Map<String, Object> inputSchema) {
            this.inputSchema = inputSchema;
            return this;
        }

        public Builder outputSchema(Map<String, Object> outputSchema) {
            this.outputSchema = outputSchema;
            return this;
        }

        public Builder sideEffect(String sideEffect) {
            this.sideEffect = sideEffect;
            return this;
        }

        public Builder requiredActions(List<String> requiredActions) {
            this.requiredActions = requiredActions;
            return this;
        }

        public Builder idempotent(boolean idempotent) {
            this.idempotent = idempotent;
            return this;
        }

        public Builder timeoutMs(Long timeoutMs) {
            this.timeoutMs = timeoutMs;
            return this;
        }

        public Builder errors(List<String> errors) {
            this.errors = errors;
            return this;
        }

        public Builder examples(List<String> examples) {
            this.examples = examples;
            return this;
        }

        public Builder metadata(Map<String, Object> metadata) {
            this.metadata = metadata;
            return this;
        }

        public OperationDescriptor build() {
            return new OperationDescriptor(name, version, description, inputSchema, outputSchema,
                    sideEffect, requiredActions, idempotent, timeoutMs, errors, examples, metadata);
        }
    }
}
