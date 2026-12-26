package cn.grandtheory.lattice.server.service.adapter.gateway;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class GatewayWebSocketHandlerTest {

    @Test
    void readsCanonicalCapabilitySummaryFromHello() {
        Map<String, Object> frame = new LinkedHashMap<>();
        frame.put("capabilitySummary", Map.of("ops", "echo"));
        assertThat(GatewayWebSocketHandler.helloCapabilitySummary(frame))
                .isEqualTo(Map.of("ops", "echo"));
    }

    @Test
    void fallsBackToLegacyCapabilitiesField() {
        Map<String, Object> frame = new LinkedHashMap<>();
        frame.put("capabilities", Map.of("ops", "echo"));
        assertThat(GatewayWebSocketHandler.helloCapabilitySummary(frame))
                .isEqualTo(Map.of("ops", "echo"));
    }

    @Test
    void acceptsMatchingCanonicalAndLegacyFields() {
        Map<String, Object> frame = new LinkedHashMap<>();
        frame.put("capabilitySummary", Map.of("ops", "echo"));
        frame.put("capabilities", Map.of("ops", "echo"));
        assertThat(GatewayWebSocketHandler.helloCapabilitySummary(frame))
                .isEqualTo(Map.of("ops", "echo"));
    }

    @Test
    void rejectsConflictingCanonicalAndLegacyFields() {
        Map<String, Object> frame = new LinkedHashMap<>();
        frame.put("capabilitySummary", Map.of("ops", "echo"));
        frame.put("capabilities", Map.of("ops", "other"));
        assertThatThrownBy(() -> GatewayWebSocketHandler.helloCapabilitySummary(frame))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must match");
    }

    @Test
    void rejectsNonObjectCapabilitySummary() {
        Map<String, Object> frame = new LinkedHashMap<>();
        frame.put("capabilitySummary", "not-an-object");
        assertThatThrownBy(() -> GatewayWebSocketHandler.helloCapabilitySummary(frame))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("JSON object");
    }
}
