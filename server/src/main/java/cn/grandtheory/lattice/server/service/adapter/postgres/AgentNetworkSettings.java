package cn.grandtheory.lattice.server.service.adapter.postgres;

import java.util.regex.Pattern;

public record AgentNetworkSettings(String jdbcUrl, String username, String password, String schema) {
    public static final String DEFAULT_SCHEMA = "agent_network";
    private static final Pattern SCHEMA_PATTERN = Pattern.compile("[A-Za-z_][A-Za-z0-9_]{0,62}");

    public AgentNetworkSettings(String jdbcUrl, String username, String password) {
        this(jdbcUrl, username, password, DEFAULT_SCHEMA);
    }

    public AgentNetworkSettings {
        if (jdbcUrl == null || jdbcUrl.isBlank()) {
            throw new IllegalArgumentException("jdbcUrl is required");
        }
        if (schema == null || schema.isBlank()) {
            schema = DEFAULT_SCHEMA;
        }
        if (!SCHEMA_PATTERN.matcher(schema).matches()) {
            throw new IllegalArgumentException("schema must be a valid PostgreSQL identifier");
        }
    }
}
