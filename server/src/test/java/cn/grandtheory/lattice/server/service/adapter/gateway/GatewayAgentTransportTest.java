package cn.grandtheory.lattice.server.service.adapter.gateway;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class GatewayAgentTransportTest {

    @Test
    void smallResultFrameIsUnchanged() {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("v", 1);
        payload.put("type", "command.result");
        payload.put("commandId", "cmd-1");
        payload.put("result", Map.of("ok", true));

        List<Map<String, Object>> frames = GatewayAgentTransport.fitResultFrames(payload);

        assertThat(frames).hasSize(1);
        assertThat(frames.get(0)).containsEntry("result", Map.of("ok", true));
        assertThat(frames.get(0)).doesNotContainKey("error");
    }

    @Test
    void smallResultWithOversizedResultIdKeepsResultAndDropsMetadata() {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("v", 1);
        payload.put("type", "command.result");
        payload.put("commandId", "cmd-1");
        payload.put("correlationId", "corr-1");
        payload.put("resultId", "r".repeat(300_000));
        payload.put("result", Map.of("ok", true));

        List<Map<String, Object>> frames = GatewayAgentTransport.fitResultFrames(payload);

        assertThat(frames).hasSize(1);
        Map<String, Object> frame = frames.get(0);
        assertThat(frame).containsEntry("result", Map.of("ok", true));
        assertThat(frame).doesNotContainKey("resultId");
        assertThat(frame).doesNotContainKey("error");
        assertThat(frame).containsEntry("commandId", "cmd-1");
        assertThat(size(frame)).isLessThanOrEqualTo(GatewayFrameCodec.MAX_FRAME_BYTES);
    }

    @Test
    void oversizedResultBecomesValidatableErrorWithRoutingKey() {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("v", 1);
        payload.put("type", "command.result");
        payload.put("commandId", "cmd-1");
        payload.put("correlationId", "corr-1");
        payload.put("resultId", "r".repeat(300_000));
        payload.put("result", Map.of("blob", "x".repeat(300_000)));

        List<Map<String, Object>> frames = GatewayAgentTransport.fitResultFrames(payload);

        assertThat(frames).hasSize(1);
        Map<String, Object> frame = frames.get(0);
        assertThat(frame.get("result")).isEqualTo(Map.of());
        assertThat(frame).doesNotContainKey("resultId");
        assertThat(frame).containsEntry("commandId", "cmd-1");
        Map<?, ?> error = (Map<?, ?>) frame.get("error");
        assertThat(error.get("code")).isEqualTo("E_VALIDATION");
        assertThat(size(frame)).isLessThanOrEqualTo(GatewayFrameCodec.MAX_FRAME_BYTES);
    }

    @Test
    void largeCommandIdListIsSplitIntoRoutableFramesPreservingSmallResult() {
        List<String> commandIds = new ArrayList<>();
        for (int i = 0; i < 30_000; i++) {
            commandIds.add("cmd-" + i);
        }
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("v", 1);
        payload.put("type", "command.result");
        payload.put("commandIds", commandIds);
        payload.put("correlationId", "c".repeat(300_000));
        payload.put("result", Map.of("ok", true));

        List<Map<String, Object>> frames = GatewayAgentTransport.fitResultFrames(payload);

        assertThat(frames).hasSizeGreaterThan(1);
        List<String> covered = new ArrayList<>();
        for (Map<String, Object> frame : frames) {
            assertThat(size(frame)).isLessThanOrEqualTo(GatewayFrameCodec.MAX_FRAME_BYTES);
            assertThat(frame.get("result")).isEqualTo(Map.of("ok", true));
            assertThat(frame).doesNotContainKey("error");
            Object ids = frame.get("commandIds");
            assertThat(ids).isInstanceOf(List.class);
            @SuppressWarnings("unchecked")
            List<String> chunk = (List<String>) ids;
            assertThat(chunk).isNotEmpty();
            covered.addAll(chunk);
        }
        assertThat(covered).containsExactlyElementsOf(commandIds);
    }

    private static int size(Map<String, Object> frame) {
        return GatewayFrameCodec.write(frame).getBytes(StandardCharsets.UTF_8).length;
    }
}
