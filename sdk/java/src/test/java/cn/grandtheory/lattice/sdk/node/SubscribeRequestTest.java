package cn.grandtheory.lattice.sdk.node;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.LinkedHashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;

class SubscribeRequestTest {

    @Test
    void copiesRawFrameAndValidatesFields() {
        Map<String, Object> raw = new LinkedHashMap<>();
        raw.put("type", "subscribe");
        Map<String, Object> nested = new LinkedHashMap<>();
        nested.put("k", "v");
        raw.put("nested", nested);
        raw.put("items", new java.util.ArrayList<>(java.util.List.of("a")));
        SubscribeRequest request = new SubscribeRequest(
                "sub-1", "s1", 0, "conn-1", 1, raw);
        raw.put("type", "changed");
        nested.put("k", "changed");

        assertThat(request.subscriptionId()).isEqualTo("sub-1");
        assertThat(request.streamId()).isEqualTo("s1");
        assertThat(request.sinceSeq()).isZero();
        assertThat(request.connectionId()).isEqualTo("conn-1");
        assertThat(request.epoch()).isEqualTo(1L);
        assertThat(request.raw()).containsEntry("type", "subscribe");
        assertThatThrownBy(() -> request.raw().put("x", "y"))
                .isInstanceOf(UnsupportedOperationException.class);
        @SuppressWarnings("unchecked")
        Map<String, Object> copiedNested =
                (Map<String, Object>) request.raw().get("nested");
        assertThat(copiedNested).containsEntry("k", "v");
        assertThatThrownBy(() -> copiedNested.put("x", "y"))
                .isInstanceOf(UnsupportedOperationException.class);
        @SuppressWarnings("unchecked")
        java.util.List<Object> copiedItems =
                (java.util.List<Object>) request.raw().get("items");
        assertThatThrownBy(() -> copiedItems.add("b"))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void rejectsInvalidFields() {
        assertThatThrownBy(() -> new SubscribeRequest(" ", "s1", 0, "conn-1", 1, Map.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SubscribeRequest("sub-1", "", 0, "conn-1", 1, Map.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SubscribeRequest("sub-1", "s1", -1, "conn-1", 1, Map.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SubscribeRequest("sub-1", "s1", 0, " ", 1, Map.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SubscribeRequest("sub-1", "s1", 0, "conn-1", 0, Map.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void preservesRawTextValuesWithoutTrimming() {
        SubscribeRequest request = new SubscribeRequest(
                " sub 1 ", " stream 1 ", 0, " conn 1 ", 1, Map.of());
        assertThat(request.subscriptionId()).isEqualTo(" sub 1 ");
        assertThat(request.streamId()).isEqualTo(" stream 1 ");
        assertThat(request.connectionId()).isEqualTo(" conn 1 ");
    }
}
