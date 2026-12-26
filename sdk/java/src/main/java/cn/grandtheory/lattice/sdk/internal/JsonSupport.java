package cn.grandtheory.lattice.sdk.internal;

import java.util.LinkedHashMap;
import java.util.Map;

import com.fasterxml.jackson.annotation.JsonInclude;

import tools.jackson.core.JacksonException;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/** Internal JSON codec shared by the caller and node sides of the SDK. */
public final class JsonSupport {

    private static final JsonMapper MAPPER = JsonMapper.builder()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .changeDefaultPropertyInclusion(inclusion -> inclusion
                    .withValueInclusion(JsonInclude.Include.NON_NULL))
            .build();

    private JsonSupport() {
    }

    public static JsonMapper mapper() {
        return MAPPER;
    }

    public static Map<String, Object> parseObject(String json) {
        if (json == null || json.isBlank()) {
            return Map.of();
        }
        try {
            Map<String, Object> parsed = MAPPER.readValue(
                    json, new TypeReference<Map<String, Object>>() { });
            return parsed == null ? Map.of() : parsed;
        } catch (JacksonException exception) {
            throw new IllegalArgumentException("invalid JSON object", exception);
        }
    }

    public static Map<String, Object> copyMap(Map<?, ?> raw) {
        if (raw == null) {
            return Map.of();
        }
        Map<String, Object> copy = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : raw.entrySet()) {
            copy.put(String.valueOf(entry.getKey()), entry.getValue());
        }
        return java.util.Collections.unmodifiableMap(copy);
    }

    public static String write(Object value) {
        try {
            return MAPPER.writeValueAsString(value == null ? Map.of() : value);
        } catch (JacksonException exception) {
            throw new IllegalStateException("cannot serialize JSON value", exception);
        }
    }

    public static <T> T convert(Object value, Class<T> type) {
        try {
            return MAPPER.convertValue(value, type);
        } catch (IllegalArgumentException | JacksonException exception) {
            throw new IllegalArgumentException("cannot convert JSON value to " + type.getSimpleName(),
                    exception);
        }
    }

    public static <T> T decode(String json, Class<T> type) {
        try {
            return MAPPER.readValue(json, type);
        } catch (JacksonException exception) {
            throw new IllegalArgumentException("invalid JSON for " + type.getSimpleName(), exception);
        }
    }

    public static <T> T decode(String json, TypeReference<T> type) {
        try {
            return MAPPER.readValue(json, type);
        } catch (JacksonException exception) {
            throw new IllegalArgumentException("invalid JSON response", exception);
        }
    }

    public static <T> T convert(Object value, TypeReference<T> type) {
        try {
            return MAPPER.convertValue(value, type);
        } catch (IllegalArgumentException | JacksonException exception) {
            throw new IllegalArgumentException("cannot convert JSON value", exception);
        }
    }
}
