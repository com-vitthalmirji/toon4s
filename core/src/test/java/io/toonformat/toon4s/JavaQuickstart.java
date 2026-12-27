package io.toonformat.toon4s;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import io.toonformat.toon4s.error.ToonError;

/**
 * The Java usage shown in the README, compiled with the build so it cannot rot. JavaQuickstartSpec
 * runs it.
 */
public final class JavaQuickstart {

    private JavaQuickstart() {}

    /** Encodes Java collections; a LinkedHashMap keeps its field order in the output. */
    public static String encode() {
        Map<String, Object> ada = new LinkedHashMap<>();
        ada.put("id", 1);
        ada.put("name", "Ada");
        Map<String, Object> bob = new LinkedHashMap<>();
        bob.put("id", 2);
        bob.put("name", "Bob");
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("users", List.of(ada, bob));

        return JToon4s.encode(payload).fold(
            toon -> toon,
            error -> { throw new IllegalStateException(error.getMessage()); });
    }

    /** Decodes TOON into the JsonValue tree; a failure carries a DecodeError. */
    public static JsonValue decode(String toon) {
        return valueOf(JToon4s.decode(toon));
    }

    /** Converts JSON text, such as a request body, to TOON. */
    public static String fromJson(String json) {
        return valueOf(JToon4s.encodeJson(json));
    }

    public static String fromJson(String json, EncodeOptions options) {
        return valueOf(JToon4s.encodeJson(json, options));
    }

    /** Converts TOON to JSON text. */
    public static String toJson(String toon) {
        return valueOf(JToon4s.decodeToJson(toon));
    }

    public static String toJson(String toon, DecodeOptions options) {
        return valueOf(JToon4s.decodeToJson(toon, options));
    }

    private static <T> T valueOf(ToonResult<? extends ToonError, T> result) {
        return result.fold(
            value -> value,
            error -> { throw new IllegalArgumentException(error.getMessage()); });
    }

    /** The error message if the input is malformed, without throwing. */
    public static Optional<String> decodeError(String toon) {
        return JToon4s.decode(toon).fold(
            value -> Optional.empty(),
            error -> Optional.of(error.getMessage()));
    }
}
