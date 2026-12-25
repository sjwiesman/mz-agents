package com.materialize.workflows;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import mz_workflows_contracts.SchemaOuterClass.Identity;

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

    Identity identity() {
        return Identity.newBuilder().addAllFields(fields).build();
    }

    /** Every record of a sealed interface needs the fields. */
    void check(String where, ValueType target) {
        var targets = ValueType.alternatives(target);
        if (fields.isEmpty()) {
            identifies(where, "the target", targets);
        }
        for (String field : fields) {
            var types = new ArrayList<ValueType>();
            for (ValueType option : targets) {
                ValueType type = option instanceof ValueType.Struct struct ? struct.fields().get(field) : null;
                if (type == null) {
                    throw new IllegalArgumentException(where + ": key: the target has no field " + field);
                }
                types.addAll(ValueType.alternatives(type));
            }
            identifies(where, field, types);
        }
    }

    /** A part is always text or always an integer, so that different values never share a key. */
    private static void identifies(String where, String what, List<ValueType> types) {
        if (!types.stream().allMatch(Key::isText) && !types.stream().allMatch(Key::isInteger)) {
            throw new IllegalArgumentException(where + ": key: " + what + " must be text or an integer");
        }
    }

    private static boolean isText(ValueType type) {
        return type == ValueType.Scalar.TEXT
                || type instanceof ValueType.Text
                || type instanceof ValueType.Literal literal && literal.isText();
    }

    private static boolean isInteger(ValueType type) {
        return type == ValueType.Scalar.INTEGER
                || type instanceof ValueType.Whole
                || type instanceof ValueType.Literal literal && literal.scalar() == ValueType.Scalar.INTEGER;
    }
}
