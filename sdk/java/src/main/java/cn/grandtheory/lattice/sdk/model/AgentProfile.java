package cn.grandtheory.lattice.sdk.model;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Pattern;

import cn.grandtheory.lattice.sdk.LatticeProtocol;

/** Generic Agent instance profile sent in the Gateway {@code hello} frame. */
public final class AgentProfile {

    private static final Pattern AGENT_ID = Pattern.compile("[A-Za-z0-9_.@-]+");
    private static final int MAX_DESCRIPTION_CODE_POINTS = 1024;
    private static final int MAX_INSTRUCTIONS_BYTES = 32 * 1024;

    private final String agentId;
    private final String agentType;
    private final String runtimeRef;
    private final String displayName;
    private final String description;
    private final String instructions;
    private final String protocolVersion;
    private final String catalogVersion;
    private final Map<String, Object> capabilitySummary;
    private final boolean capabilitySummaryConfigured;
    private final Map<String, Object> metadata;
    private final boolean metadataConfigured;

    private AgentProfile(Builder builder) {
        this.agentId = builder.agentId;
        this.agentType = blankToNull(builder.agentType);
        this.runtimeRef = blankToNull(builder.runtimeRef);
        this.displayName = blankToNull(builder.displayName);
        this.description = blankToNull(builder.description);
        this.instructions = blankToNull(builder.instructions);
        this.protocolVersion = builder.protocolVersion == null || builder.protocolVersion.isBlank()
                ? LatticeProtocol.GATEWAY_PROTOCOL_VERSION : builder.protocolVersion;
        this.catalogVersion = builder.catalogVersion == null || builder.catalogVersion.isBlank()
                ? LatticeProtocol.CATALOG_VERSION : builder.catalogVersion;
        this.capabilitySummaryConfigured = builder.capabilitySummary != null;
        this.capabilitySummary = immutableCopy(builder.capabilitySummary);
        this.metadataConfigured = builder.metadata != null;
        this.metadata = immutableCopy(builder.metadata);

        if (agentId == null || agentId.isBlank() || agentId.length() > 128
                || !AGENT_ID.matcher(agentId).matches()) {
            throw new IllegalArgumentException(
                    "agentId must be 1..128 characters matching [A-Za-z0-9_.@-]+");
        }
        if (description != null
                && description.codePointCount(0, description.length()) > MAX_DESCRIPTION_CODE_POINTS) {
            throw new IllegalArgumentException(
                    "description must be at most " + MAX_DESCRIPTION_CODE_POINTS + " code points");
        }
        if (instructions != null
                && instructions.getBytes(StandardCharsets.UTF_8).length > MAX_INSTRUCTIONS_BYTES) {
            throw new IllegalArgumentException("instructions must be at most 32 KiB UTF-8");
        }
    }

    private static Map<String, Object> immutableCopy(Map<String, Object> source) {
        if (source == null || source.isEmpty()) {
            return Map.of();
        }
        return Collections.unmodifiableMap(new LinkedHashMap<>(source));
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value;
    }

    public static Builder builder(String agentId) {
        return new Builder(agentId);
    }

    public static Builder builder(String agentId, String agentType) {
        return new Builder(agentId).agentType(agentType);
    }

    public String agentId() {
        return agentId;
    }

    public String agentType() {
        return agentType;
    }

    public String runtimeRef() {
        return runtimeRef;
    }

    public String displayName() {
        return displayName;
    }

    public String description() {
        return description;
    }

    public String instructions() {
        return instructions;
    }

    public String protocolVersion() {
        return protocolVersion;
    }

    public String catalogVersion() {
        return catalogVersion;
    }

    public Map<String, Object> capabilitySummary() {
        return capabilitySummary;
    }

    /** True when the builder explicitly set capabilitySummary (including an empty map). */
    public boolean hasCapabilitySummary() {
        return capabilitySummaryConfigured;
    }

    public Map<String, Object> metadata() {
        return metadata;
    }

    /** True when the builder explicitly set metadata (including an empty map). */
    public boolean hasMetadata() {
        return metadataConfigured;
    }

    public static final class Builder {
        private final String agentId;
        private String agentType;
        private String runtimeRef;
        private String displayName;
        private String description;
        private String instructions;
        private String protocolVersion = LatticeProtocol.GATEWAY_PROTOCOL_VERSION;
        private String catalogVersion = LatticeProtocol.CATALOG_VERSION;
        private Map<String, Object> capabilitySummary;
        private Map<String, Object> metadata;

        private Builder(String agentId) {
            this.agentId = agentId;
        }

        public Builder agentType(String agentType) {
            this.agentType = agentType;
            return this;
        }

        public Builder runtimeRef(String runtimeRef) {
            this.runtimeRef = runtimeRef;
            return this;
        }

        public Builder displayName(String displayName) {
            this.displayName = displayName;
            return this;
        }

        public Builder description(String description) {
            this.description = description;
            return this;
        }

        public Builder instructions(String instructions) {
            this.instructions = instructions;
            return this;
        }

        public Builder protocolVersion(String protocolVersion) {
            this.protocolVersion = protocolVersion;
            return this;
        }

        public Builder catalogVersion(String catalogVersion) {
            this.catalogVersion = catalogVersion;
            return this;
        }

        public Builder capabilitySummary(Map<String, Object> capabilitySummary) {
            this.capabilitySummary = capabilitySummary;
            return this;
        }

        public Builder metadata(Map<String, Object> metadata) {
            this.metadata = metadata;
            return this;
        }

        public AgentProfile build() {
            return new AgentProfile(this);
        }
    }
}
