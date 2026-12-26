package cn.grandtheory.lattice.sdk.internal;

import java.util.Locale;

/** URI host checks used to prevent sending bearer credentials over plaintext transport. */
public final class UriSafety {

    private UriSafety() {
    }

    /** True only for localhost, 127.0.0.0/8 IPv4 literals, and ::1. */
    public static boolean isLoopbackHost(String host) {
        if (host == null || host.isBlank()) {
            return false;
        }
        String normalized = host.trim().toLowerCase(Locale.ROOT);
        if ("localhost".equals(normalized) || "::1".equals(normalized)
                || "[::1]".equals(normalized)) {
            return true;
        }
        String[] parts = normalized.split("\\.", -1);
        if (parts.length != 4) {
            return false;
        }
        int first = -1;
        for (int index = 0; index < parts.length; index++) {
            String part = parts[index];
            if (part.isEmpty() || part.length() > 3) {
                return false;
            }
            for (int i = 0; i < part.length(); i++) {
                if (!Character.isDigit(part.charAt(i))) {
                    return false;
                }
            }
            int value = Integer.parseInt(part);
            if (value > 255) {
                return false;
            }
            if (index == 0) {
                first = value;
            }
        }
        return first == 127;
    }
}
