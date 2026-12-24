package com.materialize.workflows;

import java.lang.reflect.Modifier;
import java.lang.reflect.RecordComponent;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;

/** The portable structure of a Java type. Checking it here reports a bad type where it is declared. */
sealed interface ValueType {
    enum Scalar implements ValueType {
        TEXT,
        INTEGER,
        NUMBER,
        BOOLEAN,
        DECIMAL,
        TIMESTAMP
    }

    /** Fields by wire name, in the order of the contract. */
    record Struct(SortedMap<String, ValueType> fields) implements ValueType {
        public Struct {
            fields = Collections.unmodifiableSortedMap(new TreeMap<>(fields));
        }
    }

    Map<Class<?>, Scalar> SCALARS = Map.of(
            String.class, Scalar.TEXT,
            Long.class, Scalar.INTEGER,
            long.class, Scalar.INTEGER,
            Double.class, Scalar.NUMBER,
            double.class, Scalar.NUMBER,
            Boolean.class, Scalar.BOOLEAN,
            boolean.class, Scalar.BOOLEAN,
            BigDecimal.class, Scalar.DECIMAL,
            Instant.class, Scalar.TIMESTAMP);

    static ValueType of(String where, Class<?> type) {
        return of(where, type, new HashSet<>());
    }

    static Struct row(String where, Class<?> type) {
        if (of(where, type) instanceof Struct struct && !struct.fields().isEmpty()) {
            return struct;
        }
        throw new IllegalArgumentException(where + ": a row is a record with at least one component");
    }

    static String wireName(RecordComponent component) {
        WireName alias = component.getAnnotation(WireName.class);
        return alias == null ? component.getName() : alias.value();
    }

    private static ValueType of(String where, Class<?> type, Set<Class<?>> enclosing) {
        if (type == null) {
            throw new IllegalArgumentException(where + ": a type is required");
        }
        Scalar scalar = SCALARS.get(type);
        if (scalar != null) {
            return scalar;
        }
        if (!type.isRecord()) {
            throw new IllegalArgumentException(where + ": " + type.getTypeName()
                    + " has no portable form. Use String, long, double, boolean, BigDecimal, Instant or a record of these");
        }
        // A binding reads components without deep reflection, so the record has to be accessible to it.
        if (!Modifier.isPublic(type.getModifiers())
                || !type.getModule().isExported(type.getPackageName(), ValueType.class.getModule())) {
            throw new IllegalArgumentException(
                    where + ": " + type.getTypeName() + " must be public and in a package that its module exports");
        }
        if (type.getTypeParameters().length > 0) {
            throw new IllegalArgumentException(where + ": " + type.getTypeName() + " cannot have type parameters");
        }
        if (!enclosing.add(type)) {
            throw new IllegalArgumentException(where + ": " + type.getTypeName() + " contains itself");
        }
        var fields = new TreeMap<String, ValueType>(Checks.CODE_POINTS);
        for (RecordComponent component : type.getRecordComponents()) {
            String at = where + "." + component.getName();
            String name = Checks.text(at, "a wire name", wireName(component));
            if (fields.put(name, of(at, component.getType(), enclosing)) != null) {
                throw new IllegalArgumentException(at + ": two components have the wire name " + name);
            }
        }
        enclosing.remove(type);
        return new Struct(fields);
    }
}
