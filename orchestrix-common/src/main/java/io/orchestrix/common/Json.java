package io.orchestrix.common;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

public final class Json {
    public static final ObjectMapper MAPPER = new ObjectMapper().registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    /** Encodes a value for the wire or storage. @param value value to encode @return JSON tree */
    public static JsonNode tree(Object value) { return MAPPER.valueToTree(value); }

    /** Creates a mutable JSON object. @return empty object */
    public static ObjectNode object() { return MAPPER.createObjectNode(); }

    /** Converts a JSON tree into a typed message. @param node source @param type target @return decoded value */
    public static <T> T read(JsonNode node, Class<T> type) { return MAPPER.convertValue(node, type); }

    /** Encodes a value as text. @param value source @return JSON text */
    public static String encode(Object value) {
        try { return MAPPER.writeValueAsString(value); }
        catch (Exception e) { throw new IllegalArgumentException("Cannot encode JSON", e); }
    }

    /** Reads stored JSON. @param value source @param type target @return decoded object */
    public static <T> T decode(String value, Class<T> type) {
        try { return MAPPER.readValue(value, type); }
        catch (Exception e) { throw new IllegalArgumentException("Invalid JSON", e); }
    }
}
