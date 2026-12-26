package cn.grandtheory.lattice.sdk.node;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * L2 {@code catalog.request} received from the Gateway. {@code sourceRef} is the
 * server-authenticated caller identifier; it is {@code null} when talking to older
 * gateways that do not send it, in which case handlers must fall back to the
 * default visible operation set (never assume full access).
 */
public record CatalogRequest(String requestId, String sourceRef, Map<String, Object> raw) {

    public CatalogRequest {
        raw = raw == null
                ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(raw));
    }
}
