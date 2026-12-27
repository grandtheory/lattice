package cn.grandtheory.lattice.sdk.node;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Result returned by a {@link CommandHandler}. The result map is opaque to the
 * Gateway; failures set the protocol {@code error} envelope and a matching
 * {@code result.error} object for compatibility with v44-style adapters.
 */
public final class CommandReply {

    private final Map<String, Object> result;
    private final String errorCode;
    private final String errorMessage;
    private final boolean retryable;
    private final Runnable afterResult;

    private CommandReply(Map<String, Object> result, String errorCode, String errorMessage,
                         boolean retryable, Runnable afterResult) {
        this.result = result == null
                ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(result));
        this.errorCode = errorCode;
        this.errorMessage = errorMessage;
        this.retryable = retryable;
        this.afterResult = afterResult;
    }

    public static CommandReply success(Map<String, Object> result) {
        return new CommandReply(result, null, null, false, null);
    }

    public static CommandReply success() {
        return success(Map.of());
    }

    public static CommandReply failure(String code, String message) {
        return failure(code, message, false);
    }

    public static CommandReply failure(String code, String message, boolean retryable) {
        if (code == null || code.isBlank()) {
            throw new IllegalArgumentException("error code must not be blank");
        }
        return new CommandReply(null, code, message == null ? code : message, retryable, null);
    }

    public static CommandReply failure(String code, String message, boolean retryable,
                                       Map<String, Object> result) {
        if (code == null || code.isBlank()) {
            throw new IllegalArgumentException("error code must not be blank");
        }
        return new CommandReply(result, code, message == null ? code : message, retryable, null);
    }

    /**
     * Returns a copy of this reply with an action to run after the SDK attempts to send
     * the {@code result} frame. The original reply is unchanged.
     */
    public CommandReply withAfterResult(Runnable action) {
        Objects.requireNonNull(action, "action");
        return new CommandReply(result, errorCode, errorMessage, retryable, action);
    }

    /** Action to run after the result frame send attempt, or {@code null} when unset. */
    public Runnable afterResult() {
        return afterResult;
    }

    public boolean failed() {
        return errorCode != null;
    }

    public Map<String, Object> result() {
        if (errorCode == null) {
            return result;
        }
        Map<String, Object> body = new LinkedHashMap<>(result);
        Map<String, Object> error = new LinkedHashMap<>();
        error.put("code", errorCode);
        error.put("message", errorMessage);
        error.put("retryable", retryable);
        body.putIfAbsent("error", error);
        return Collections.unmodifiableMap(body);
    }

    public Map<String, Object> error() {
        if (errorCode == null) {
            return null;
        }
        Map<String, Object> error = new LinkedHashMap<>();
        error.put("code", errorCode);
        error.put("message", errorMessage);
        error.put("retryable", retryable);
        return Collections.unmodifiableMap(error);
    }

    public String errorCode() {
        return errorCode;
    }

    public String errorMessage() {
        return errorMessage;
    }
}
