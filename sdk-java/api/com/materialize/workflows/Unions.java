package com.materialize.workflows;

import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Tells the options of a union apart. JSON does not name the option, so it follows from the fields of an
 * object and the kind of value in each. Nothing below these fields matters, so reading never backtracks.
 */
final class Unions {
    private enum Kind {
        OBJECT,
        ARRAY,
        TEXT,
        NUMBER,
        BOOLEAN,
        NULL
    }

    private Unions() {}

    /** Whether two records have the same fields, and no field tells them apart. */
    static boolean ambiguous(ValueType left, ValueType right) {
        return ValueType.resolve(left) instanceof ValueType.Struct one
                && ValueType.resolve(right) instanceof ValueType.Struct other
                && one.fields().keySet().equals(other.fields().keySet())
                && one.fields().entrySet().stream()
                        .allMatch(field -> overlap(field.getValue(), other.fields().get(field.getKey())));
    }

    /**
     * The index of the option for JSON without whitespace, or -1. The record with the most fields wins,
     * because a row can have columns that a record leaves out.
     */
    static int pick(List<ValueType> options, String json) {
        Map<String, String> members = json.startsWith("{") ? Json.members(json) : Map.of();
        int best = -1;
        int most = -1;
        for (int i = 0; i < options.size(); i++) {
            int fields = 0;
            boolean fits = admits(options.get(i), json);
            if (fits && ValueType.resolve(options.get(i)) instanceof ValueType.Struct struct) {
                fields = struct.fields().size();
                fits = struct.fields().entrySet().stream().allMatch(field -> {
                    String value = members.get(field.getKey());
                    return value != null && admits(field.getValue(), value);
                });
            }
            if (fits && fields > most) {
                best = i;
                most = fields;
            }
        }
        return best;
    }

    /** Whether the kind of the value fits, and for a literal the value itself. */
    static boolean admits(ValueType type, String json) {
        return ValueType.alternatives(type).stream()
                .anyMatch(option -> option instanceof ValueType.Literal literal
                        ? literal.values().contains(json.startsWith("\"") ? Json.quote(Json.text(json)) : json)
                        : kinds(option).contains(kind(json)));
    }

    private static boolean overlap(ValueType left, ValueType right) {
        for (ValueType one : ValueType.alternatives(left)) {
            for (ValueType other : ValueType.alternatives(right)) {
                boolean both = one instanceof ValueType.Literal some && other instanceof ValueType.Literal more
                        ? some.values().stream().anyMatch(more.values()::contains)
                        : kinds(one).stream().anyMatch(kinds(other)::contains);
                if (both) {
                    return true;
                }
            }
        }
        return false;
    }

    private static Kind kind(String json) {
        return switch (json.charAt(0)) {
            case '{' -> Kind.OBJECT;
            case '[' -> Kind.ARRAY;
            case '"' -> Kind.TEXT;
            case 't', 'f' -> Kind.BOOLEAN;
            case 'n' -> Kind.NULL;
            default -> Kind.NUMBER;
        };
    }

    /** The kinds that reading accepts. The type is not a reference or union. */
    private static Set<Kind> kinds(ValueType type) {
        return switch (type) {
            case ValueType.Scalar scalar ->
                switch (scalar) {
                    case TEXT, TIMESTAMP -> EnumSet.of(Kind.TEXT);
                    case INTEGER, NUMBER -> EnumSet.of(Kind.NUMBER);
                    case BOOLEAN -> EnumSet.of(Kind.BOOLEAN);
                    // Materialize writes a decimal as a number.
                    case DECIMAL -> EnumSet.of(Kind.TEXT, Kind.NUMBER);
                    case JSON -> EnumSet.allOf(Kind.class);
                    case NULL -> EnumSet.of(Kind.NULL);
                };
            case ValueType.Whole _ -> EnumSet.of(Kind.NUMBER);
            case ValueType.Text _ -> EnumSet.of(Kind.TEXT);
            case ValueType.Literal literal -> EnumSet.of(literal.isText() ? Kind.TEXT : Kind.NUMBER);
            case ValueType.ListOf _ -> EnumSet.of(Kind.ARRAY);
            case ValueType.MapOf _, ValueType.Struct _ -> EnumSet.of(Kind.OBJECT);
            case ValueType.Ref _, ValueType.Union _ -> throw new AssertionError(type);
        };
    }
}
