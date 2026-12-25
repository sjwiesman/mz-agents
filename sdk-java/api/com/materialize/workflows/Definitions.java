package com.materialize.workflows;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;

/** Names the recursive types in a type. Every other type is written out where it is used. */
final class Definitions {
    private final Set<ValueType.Ref> refs = new LinkedHashSet<>();
    private final Map<ValueType, String> names = new IdentityHashMap<>();
    private final SortedMap<String, ValueType> types = new TreeMap<>(Checks.CODE_POINTS);

    Definitions(ValueType root) {
        collect(root);
        for (ValueType.Ref ref : refs) {
            String simple = ref.type().getSimpleName();
            boolean shared = refs.stream()
                    .anyMatch(other -> other != ref && other.type().getSimpleName().equals(simple));
            String name = shared ? ref.type().getName() : simple;
            names.put(ref.target(), name);
            types.put(name, ref.target());
        }
    }

    /** The name of a recursive type or of a reference to one, and otherwise null. */
    String name(ValueType type) {
        return names.get(ValueType.resolve(type));
    }

    /** Recursive types by name, in the order of the contract. */
    SortedMap<String, ValueType> types() {
        return Collections.unmodifiableSortedMap(types);
    }

    private void collect(ValueType type) {
        switch (type) {
            case ValueType.Ref ref -> {
                if (refs.add(ref)) {
                    collect(ref.target());
                }
            }
            case ValueType.Struct struct -> struct.fields().values().forEach(this::collect);
            case ValueType.Union union -> union.options().forEach(this::collect);
            case ValueType.ListOf list -> collect(list.item());
            case ValueType.TupleOf tuple -> tuple.items().forEach(this::collect);
            case ValueType.MapOf map -> collect(map.value());
            case ValueType.Scalar _, ValueType.Whole _, ValueType.Text _, ValueType.Literal _ -> {}
        }
    }
}
