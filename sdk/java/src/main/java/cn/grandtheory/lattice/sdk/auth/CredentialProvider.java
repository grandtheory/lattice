package cn.grandtheory.lattice.sdk.auth;

import java.util.Objects;

/**
 * Supplies a credential token on demand. Implementations must not log or otherwise
 * expose the returned value; the SDK only places it in the Authorization header.
 */
@FunctionalInterface
public interface CredentialProvider {

    /** Returns the current bearer token. Called before each authentication. */
    String token();

    static CredentialProvider staticToken(String token) {
        if (token == null || token.isBlank()) {
            throw new IllegalArgumentException("token must not be blank");
        }
        String fixed = token;
        return () -> fixed;
    }

    static CredentialProvider fromEnvironment(String environmentVariable) {
        Objects.requireNonNull(environmentVariable, "environmentVariable");
        if (environmentVariable.isBlank()) {
            throw new IllegalArgumentException("environmentVariable must not be blank");
        }
        return () -> {
            String value = System.getenv(environmentVariable);
            if (value == null || value.isBlank()) {
                throw new IllegalStateException(
                        "credential environment variable is not set: " + environmentVariable);
            }
            return value;
        };
    }
}
