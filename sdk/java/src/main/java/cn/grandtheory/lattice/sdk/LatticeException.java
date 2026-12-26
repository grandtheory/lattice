package cn.grandtheory.lattice.sdk;

/** Base runtime exception for Lattice SDK transport, protocol and API failures. */
public class LatticeException extends RuntimeException {

    private final String code;
    private final int httpStatus;
    private final boolean retryable;
    private final String correlationId;

    public LatticeException(String code, String message, boolean retryable,
                            int httpStatus, String correlationId, Throwable cause) {
        super(message == null || message.isBlank() ? code : message, cause);
        this.code = code == null || code.isBlank() ? "E_UNKNOWN" : code;
        this.retryable = retryable;
        this.httpStatus = httpStatus;
        this.correlationId = correlationId;
    }

    public LatticeException(String code, String message, Throwable cause) {
        this(code, message, false, 0, null, cause);
    }

    public LatticeException(String code, String message, boolean retryable) {
        this(code, message, retryable, 0, null, null);
    }

    public LatticeException(String code, String message, boolean retryable, Throwable cause) {
        this(code, message, retryable, 0, null, cause);
    }

    public String code() {
        return code;
    }

    /** HTTP status when this failure came from the HTTP API; 0 otherwise. */
    public int httpStatus() {
        return httpStatus;
    }

    public boolean retryable() {
        return retryable;
    }

    public String correlationId() {
        return correlationId;
    }
}
