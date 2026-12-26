package cn.grandtheory.lattice.sdk.model;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Result of a command submitted through the HTTP caller API or returned as a
 * {@code command.result} frame. {@code result} is the opaque payload produced by
 * the target Agent; its shape is defined by the target operation.
 */
public record CommandOutcome(
        String commandId,
        String correlationId,
        String status,
        boolean duplicate,
        Map<String, Object> result,
        String errorCode,
        String errorMessage,
        String resultRef) {

    public CommandOutcome {
        result = result == null
                ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(result));
    }

    public boolean succeeded() {
        return "SUCCEEDED".equalsIgnoreCase(status) && (errorCode == null || errorCode.isBlank());
    }

    public boolean failed() {
        return "FAILED".equalsIgnoreCase(status)
                || "UNKNOWN".equalsIgnoreCase(status)
                || (errorCode != null && !errorCode.isBlank());
    }
}
