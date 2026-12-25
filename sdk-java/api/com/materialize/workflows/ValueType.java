package com.materialize.workflows;

import java.lang.reflect.AnnotatedType;
import java.lang.reflect.RecordComponent;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * The portable structure of a Java type, as in schema.proto. Checking it here reports a bad type where it
 * is declared. {@link TypeReader} derives it, and {@link Schemas} exports it.
 */
sealed interface ValueType {
    /** Types without limits. An integer or text with limits is a {@link Whole}, {@link Text} or {@link Literal}. */
    enum Scalar implements ValueType {
        TEXT,
        INTEGER,
        NUMBER,
        BOOLEAN,
        DECIMAL,
        TIMESTAMP,
        /** Any value, which is an {@code Object} in Java. */
        JSON,
        NULL
    }

    /** Both ends are included. The greatest {@code int} stands for no maximum. */
    record Size(int min, int max) {
        static final Size ANY = new Size(0, Integer.MAX_VALUE);

        boolean holds(int length) {
            return min <= length && length <= max;
        }

        boolean hasMax() {
            return max != Integer.MAX_VALUE;
        }
    }

    /** An integer with limits. The ends of {@code long} stand for none. */
    record Whole(long min, long max) implements ValueType {
        boolean holds(long value) {
            return min <= value && value <= max;
        }
    }

    record Text(Size size) implements ValueType {
        boolean holds(String text) {
            return size.holds(text.codePointCount(0, text.length()));
        }
    }

    /** The canonical JSON of each value, in the order of the contract. All have the same scalar type. */
    record Literal(List<String> values) implements ValueType {
        public Literal {
            values = values.stream().sorted(Checks.CODE_POINTS).toList();
        }

        /** Text, an integer, a number or a boolean. Canonical numbers have a point or an exponent. */
        Scalar scalar() {
            String first = values.getFirst();
            return switch (first.charAt(0)) {
                case '"' -> Scalar.TEXT;
                case 't', 'f' -> Scalar.BOOLEAN;
                default -> first.contains(".") || first.contains("e") ? Scalar.NUMBER : Scalar.INTEGER;
            };
        }

        boolean isText() {
            return scalar() == Scalar.TEXT;
        }
    }

    record ListOf(ValueType item, Size size) implements ValueType {}

    /** The elements of a {@link Tuple} record, in the order of its components. */
    record TupleOf(List<ValueType> items) implements ValueType {
        public TupleOf {
            items = List.copyOf(items);
        }
    }

    record MapOf(ValueType key, ValueType value, Size size) implements ValueType {}

    /**
     * Fields by wire name, in the order of the contract. For an {@link Arguments} record the arguments are
     * the names in the order of the components, and otherwise they are null.
     */
    record Struct(SortedMap<String, ValueType> fields, List<String> arguments) implements ValueType {
        public Struct {
            fields = Collections.unmodifiableSortedMap(new TreeMap<>(fields));
            arguments = arguments == null ? null : List.copyOf(arguments);
        }
    }

    /** An {@code Optional} has its own type and then null. A sealed interface has one option for each record. */
    record Union(List<ValueType> options) implements ValueType {
        public Union {
            options = List.copyOf(options);
        }
    }

    /** A type inside itself. The target is set once, before anything else sees the type. */
    final class Ref implements ValueType {
        private final Class<?> type;
        private ValueType target;

        Ref(Class<?> type) {
            this.type = type;
        }

        Class<?> type() {
            return type;
        }

        ValueType target() {
            return target;
        }

        void resolve(ValueType found) {
            target = found;
        }

        /** Leaves out the target, which contains this. */
        @Override
        public String toString() {
            return "Ref[" + type.getTypeName() + "]";
        }
    }

    Map<Class<?>, Scalar> SCALARS = Map.ofEntries(
            Map.entry(String.class, Scalar.TEXT),
            Map.entry(Long.class, Scalar.INTEGER),
            Map.entry(long.class, Scalar.INTEGER),
            Map.entry(Double.class, Scalar.NUMBER),
            Map.entry(double.class, Scalar.NUMBER),
            Map.entry(Boolean.class, Scalar.BOOLEAN),
            Map.entry(boolean.class, Scalar.BOOLEAN),
            Map.entry(BigDecimal.class, Scalar.DECIMAL),
            Map.entry(Instant.class, Scalar.TIMESTAMP),
            Map.entry(Object.class, Scalar.JSON),
            Map.entry(Void.class, Scalar.NULL),
            Map.entry(void.class, Scalar.NULL));

    /** The type of a class token. This alone can be an argument list, which {@link #value} rejects. */
    static ValueType of(String where, Class<?> type) {
        return TypeReader.read(where, type, null);
    }

    /** The type of a record component, with the limits in its annotations. */
    static ValueType of(String where, AnnotatedType type) {
        return TypeReader.read(where, type.getType(), type);
    }

    /** The type of a row, whose components are its fields. */
    static Struct row(String where, Class<?> type) {
        if (of(where, type) instanceof Struct struct
                && !struct.fields().isEmpty()
                && !isArguments(struct)
                && !RecordForms.isInline(type)) {
            return struct;
        }
        throw new IllegalArgumentException(
                where + ": a row is a record with at least one component, without @Arguments, @Inline or @Tuple");
    }

    static boolean isArguments(ValueType type) {
        return type instanceof Struct struct && struct.arguments() != null;
    }

    /** Returns the type if it is one value, and rejects an argument list. */
    static ValueType value(ValueType type) {
        if (isArguments(type)) {
            throw new IllegalArgumentException(
                    "an @Arguments record is only the input of a compute or observable, and not a value");
        }
        return type;
    }

    static String wireName(RecordComponent component) {
        WireName alias = component.getAnnotation(WireName.class);
        return alias == null ? component.getName() : alias.value();
    }

    /** The type behind a reference. */
    static ValueType resolve(ValueType type) {
        return type instanceof Ref ref ? resolve(ref.target()) : type;
    }

    /** The types that a value can have, behind references and unions. */
    static List<ValueType> alternatives(ValueType type) {
        ValueType resolved = resolve(type);
        return resolved instanceof Union union
                ? union.options().stream().flatMap(option -> alternatives(option).stream()).toList()
                : List.of(resolved);
    }
}
