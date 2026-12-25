package com.materialize.workflows;

import java.math.BigDecimal;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.stream.IntStream;

/**
 * Tells the options of a union apart. JSON does not name the option, so it follows from the kind of the
 * value, and from the kinds of the fields of an object or the elements of a tuple. Nothing below these
 * matters, so reading never backtracks.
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

    /**
     * Whether nothing tells two options apart. Records differ in their fields or in the value of one, and
     * tuples in their length or in one element. Other values differ in their kind or as literals.
     */
    static boolean ambiguous(ValueType left, ValueType right) {
        return any(left, right, (one, other) -> {
            if (one instanceof ValueType.Struct(var some, _) && other instanceof ValueType.Struct(var more, _)) {
                return some.keySet().equals(more.keySet())
                        && some.keySet().stream().allMatch(name -> overlap(some.get(name), more.get(name)));
            }
            if (one instanceof ValueType.TupleOf(var some) && other instanceof ValueType.TupleOf(var more)) {
                return some.size() == more.size()
                        && IntStream.range(0, some.size()).allMatch(i -> overlap(some.get(i), more.get(i)));
            }
            return overlap(one, other);
        });
    }

    /**
     * The index of the option for JSON without whitespace, or -1. The record with the most fields wins,
     * because a row can have columns that a record leaves out.
     */
    static int pick(List<ValueType> options, String json) {
        Map<String, String> members = json.startsWith("{") ? Json.members(json) : Map.of();
        List<String> items = json.startsWith("[") ? Json.items(json) : List.of();
        int best = -1;
        int most = -1;
        for (int i = 0; i < options.size(); i++) {
            for (ValueType option : ValueType.alternatives(options.get(i))) {
                int fields = 0;
                boolean fits = admits(option, json);
                if (fits && option instanceof ValueType.Struct struct) {
                    fields = struct.fields().size();
                    fits = struct.fields().entrySet().stream().allMatch(field -> {
                        String value = members.get(field.getKey());
                        return value != null && admits(field.getValue(), value);
                    });
                } else if (fits && option instanceof ValueType.TupleOf(var types)) {
                    fits = types.size() == items.size()
                            && IntStream.range(0, types.size()).allMatch(at -> admits(types.get(at), items.get(at)));
                }
                if (fits && fields > most) {
                    best = i;
                    most = fields;
                }
            }
        }
        return best;
    }

    /** Whether the kind of the value fits, and for a literal the value itself. */
    static boolean admits(ValueType type, String json) {
        return ValueType.alternatives(type).stream()
                .anyMatch(option -> option instanceof ValueType.Literal literal
                        ? admits(literal, json)
                        : kinds(option).contains(kind(json)));
    }

    /** Whether JSON in any spelling is one of the values. */
    private static boolean admits(ValueType.Literal literal, String json) {
        if (json.startsWith("\"")) {
            return literal.values().contains(Json.quote(Json.text(json)));
        }
        if (literal.scalar() != ValueType.Scalar.NUMBER || kind(json) != Kind.NUMBER) {
            return literal.values().contains(json);
        }
        try {
            return literal.values().contains(ValueCodec.writeNumber(ValueCodec.readNumber(json)));
        } catch (IllegalArgumentException inexact) {
            return false;
        }
    }

    private static boolean overlap(ValueType left, ValueType right) {
        return any(left, right, (one, other) -> {
            if (!(one instanceof ValueType.Literal some && other instanceof ValueType.Literal more)) {
                return kinds(one).stream().anyMatch(kinds(other)::contains);
            }
            if (kinds(some).contains(Kind.NUMBER) && kinds(more).contains(Kind.NUMBER)) {
                // JSON can spell the number 1.0 as the integer 1, so equal amounts are the same.
                return some.values().stream().map(BigDecimal::new).anyMatch(value ->
                        more.values().stream().map(BigDecimal::new).anyMatch(same -> value.compareTo(same) == 0));
            }
            return some.values().stream().anyMatch(more.values()::contains);
        });
    }

    /** Whether the test holds for some type that each side can have. */
    private static boolean any(ValueType left, ValueType right, BiPredicate<ValueType, ValueType> test) {
        var others = ValueType.alternatives(right);
        return ValueType.alternatives(left).stream()
                .anyMatch(one -> others.stream().anyMatch(other -> test.test(one, other)));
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
            case ValueType.Literal literal -> kinds(literal.scalar());
            case ValueType.ListOf _, ValueType.TupleOf _ -> EnumSet.of(Kind.ARRAY);
            case ValueType.MapOf _, ValueType.Struct _ -> EnumSet.of(Kind.OBJECT);
            case ValueType.Ref _, ValueType.Union _ -> throw new AssertionError(type);
        };
    }
}
