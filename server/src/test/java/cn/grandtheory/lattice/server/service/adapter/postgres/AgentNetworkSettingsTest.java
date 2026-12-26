package cn.grandtheory.lattice.server.service.adapter.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class AgentNetworkSettingsTest {

    @Test
    void defaultsSchemaAndValidatesIdentifier() {
        AgentNetworkSettings defaulted = new AgentNetworkSettings("jdbc:postgresql://localhost/db",
                "user", "secret");
        assertThat(defaulted.schema()).isEqualTo(AgentNetworkSettings.DEFAULT_SCHEMA);

        AgentNetworkSettings custom = new AgentNetworkSettings("jdbc:postgresql://localhost/db",
                "user", "secret", "lattice_staging");
        assertThat(custom.schema()).isEqualTo("lattice_staging");

        assertThatThrownBy(() -> new AgentNetworkSettings("jdbc:postgresql://localhost/db",
                "user", "secret", "bad; DROP SCHEMA public"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("schema");
        assertThatThrownBy(() -> new AgentNetworkSettings(" ", "user", "secret"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("jdbcUrl");
    }
}
