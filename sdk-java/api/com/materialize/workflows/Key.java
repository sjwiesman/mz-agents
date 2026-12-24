package com.materialize.workflows;

import java.util.HashSet;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Which part of a target names the thing that an action changes. Two requests with the same key are
 * the same request, whichever workflow makes them.
 *
 * <p>Fields go by their portable names, so by the {@link WireName} where there is one. Each is text or
 * an integer.
 */
public final class Key {
    /** In order, or none for the target itself. */
    private final List<String> fields;

    private Key(List<String> fields) {
        this.fields = fields;
    }

    /**
     * Uses one field of the target.
     *
     * @param name the portable name of a text or integer field
     * @return the key
     */
    public static Key field(String name) {
        return fields(name);
    }

    /**
     * Uses several fields together, in this order. A key of load and dock lets a workflow try several
     * docks for one load, because each is a separate request.
     *
     * @param names the portable names of text or integer fields
     * @return the key
     */
    public static Key fields(String... names) {
        if (names.length == 0 || new HashSet<>(List.of(names)).size() != names.length) {
            throw new IllegalArgumentException("key: name at least one field, and each only once");
        }
        return new Key(List.of(names));
    }

    /**
     * Uses the whole target, which must be text or an integer.
     *
     * @return the key
     */
    public static Key self() {
        return new Key(List.of());
    }

    List<String> fields() {
        return fields;
    }

    /** The key of a target, which is canonical JSON. The core derives the same one. */
    String of(String target) {
        if (fields.isEmpty()) {
            return part(target);
        }
        var members = Json.members(target);
        if (fields.size() == 1) {
            return part(members.get(fields.getFirst()));
        }
        // The escapes of JSON Pointer keep a/b and c apart from a and b/c.
        return fields.stream()
                .map(field -> part(members.get(field)).replace("~", "~0").replace("/", "~1"))
                .collect(Collectors.joining("/"));
    }

    private static String part(String json) {
        return json.startsWith("\"") ? Json.text(json) : json;
    }

    void check(String where, ValueType target) {
        if (fields.isEmpty()) {
            identifies(where, "the target", target);
        }
        for (String field : fields) {
            identifies(where, field, target instanceof ValueType.Struct struct ? struct.fields().get(field) : null);
        }
    }

    private static void identifies(String where, String what, ValueType type) {
        if (type == null) {
            throw new IllegalArgumentException(where + ": key: the target has no field " + what);
        }
        if (type != ValueType.Scalar.TEXT && type != ValueType.Scalar.INTEGER) {
            throw new IllegalArgumentException(where + ": key: " + what + " must be text or an integer");
        }
    }
}
