package com.materialize.workflows;

import java.lang.reflect.AnnotatedArrayType;
import java.lang.reflect.AnnotatedParameterizedType;
import java.lang.reflect.AnnotatedType;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.RecordComponent;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

/**
 * Derives the {@link ValueType} of one Java type.
 *
 * <p>A record or sealed interface inside itself becomes a reference. Components are read in the order of
 * their wire names, so which types become references does not depend on the order in the source.
 */
final class TypeReader {
    /** A record or sealed interface, whose reference has a target once it is read. */
    private record Named(String where, ValueType.Ref ref) {}

    private record Sealed(String where, List<Class<?>> records, List<ValueType> options) {}

    private final Map<Class<?>, Named> named = new HashMap<>();
    private final Set<ValueType.Ref> used = new LinkedHashSet<>();
    private final List<Sealed> unions = new ArrayList<>();

    private TypeReader() {}

    /** Reads a type. The annotated type is null for a class token. */
    static ValueType read(String where, Type type, AnnotatedType annotated) {
        var reader = new TypeReader();
        ValueType found = reader.type(where, type, annotated);
        // These follow references, so they wait until every reference has its target.
        for (ValueType.Ref ref : reader.used) {
            if (!finite(ref, new HashSet<>())) {
                throw new IllegalArgumentException(reader.named.get(ref.type()).where() + ": "
                        + ref.type().getTypeName() + " contains itself. Put an Optional, List or Map in between");
            }
        }
        reader.unions.forEach(TypeReader::distinct);
        return found;
    }

    /** The records of a sealed interface, in the order that it permits them. */
    static List<Class<?>> records(Class<?> type) {
        var records = new LinkedHashSet<Class<?>>();
        for (Class<?> permitted : type.getPermittedSubclasses()) {
            if (permitted.isRecord()) {
                records.add(permitted);
            } else if (isUnion(permitted)) {
                records.addAll(records(permitted));
            } else {
                throw new IllegalArgumentException(permitted.getTypeName()
                        + " has no portable form. A sealed interface permits records and sealed interfaces");
            }
        }
        return List.copyOf(records);
    }

    /** The constants of an enum by their portable text. */
    static Map<String, Object> constants(Class<?> type) {
        var constants = new TreeMap<String, Object>(Checks.CODE_POINTS);
        for (Object constant : type.getEnumConstants()) {
            String name = ((Enum<?>) constant).name();
            WireValue alias;
            try {
                alias = type.getField(name).getAnnotation(WireValue.class);
            } catch (NoSuchFieldException impossible) {
                throw new AssertionError(impossible);
            }
            String text = alias == null ? name : alias.value();
            if (!Checks.unicode(text)) {
                throw new IllegalArgumentException(type.getTypeName() + "." + name + ": text is valid Unicode");
            }
            if (constants.put(text, constant) != null) {
                throw new IllegalArgumentException(
                        type.getTypeName() + ": two constants have the wire value " + text);
            }
        }
        if (constants.isEmpty()) {
            throw new IllegalArgumentException(type.getTypeName() + " needs a constant");
        }
        return constants;
    }

    private static boolean isUnion(Class<?> type) {
        return type.isInterface() && type.isSealed();
    }

    private ValueType type(String where, Type type, AnnotatedType annotated) {
        if (type == null) {
            throw new IllegalArgumentException(where + ": a type is required");
        }
        Length length = annotated == null ? null : annotated.getAnnotation(Length.class);
        Range range = annotated == null ? null : annotated.getAnnotation(Range.class);
        OneOf oneOf = annotated == null ? null : annotated.getAnnotation(OneOf.class);

        boolean isText = type == String.class;
        boolean isInt = type == int.class || type == Integer.class;
        boolean isInteger = isInt || type == long.class || type == Long.class;
        boolean hasItems = type instanceof Class<?> array && array.isArray()
                || type instanceof ParameterizedType generic
                        && (generic.getRawType() == List.class || generic.getRawType() == Map.class);
        if (length != null && !isText && !hasItems) {
            throw new IllegalArgumentException(where + ": @Length is for text, lists, arrays and maps");
        }
        if (range != null && !isInteger) {
            throw new IllegalArgumentException(where + ": @Range is for long and int");
        }
        if (oneOf != null) {
            if (!isText && !isInteger) {
                throw new IllegalArgumentException(where + ": @OneOf is for text, long and int");
            }
            if (length != null || range != null) {
                throw new IllegalArgumentException(where + ": @OneOf allows no other limit");
            }
            return literal(where, oneOf, isText, isInt);
        }
        if (isInteger) {
            return integer(where, range, isInt);
        }

        ValueType.Size size = size(where, length);
        if (isText) {
            return size.equals(ValueType.Size.ANY) ? ValueType.Scalar.TEXT : new ValueType.Text(size);
        }
        return switch (type) {
            case Class<?> array when array.isArray() -> {
                AnnotatedType item =
                        annotated instanceof AnnotatedArrayType of ? of.getAnnotatedGenericComponentType() : null;
                yield new ValueType.ListOf(type(where + "[]", array.getComponentType(), item), size);
            }
            case Class<?> plain -> plain(where, plain);
            case ParameterizedType generic when generic.getRawType() == List.class ->
                new ValueType.ListOf(argument(where + "[]", generic, annotated, 0), size);
            case ParameterizedType generic when generic.getRawType() == Map.class -> {
                if (generic.getActualTypeArguments()[0] != String.class) {
                    throw new IllegalArgumentException(where + ": the keys of a map are String");
                }
                yield new ValueType.MapOf(
                        argument(where + " key", generic, annotated, 0),
                        argument(where + "{}", generic, annotated, 1),
                        size);
            }
            case ParameterizedType generic when generic.getRawType() == Optional.class -> {
                Type inner = generic.getActualTypeArguments()[0];
                if (inner == Void.class
                        || inner instanceof ParameterizedType nested && nested.getRawType() == Optional.class) {
                    throw new IllegalArgumentException(
                            where + ": an empty Optional is null, so its type cannot be null too");
                }
                yield new ValueType.Union(
                        List.of(argument(where, generic, annotated, 0), ValueType.Scalar.NULL));
            }
            default -> throw unknown(where, type);
        };
    }

    private ValueType argument(String where, ParameterizedType type, AnnotatedType annotated, int index) {
        AnnotatedType argument = annotated instanceof AnnotatedParameterizedType of
                ? of.getAnnotatedActualTypeArguments()[index]
                : null;
        return type(where, type.getActualTypeArguments()[index], argument);
    }

    private static ValueType literal(String where, OneOf oneOf, boolean isText, boolean isInt) {
        int count = isText ? oneOf.value().length : oneOf.integers().length;
        int others = isText ? oneOf.integers().length : oneOf.value().length;
        if (count == 0 || others > 0) {
            throw new IllegalArgumentException(
                    where + ": @OneOf needs " + (isText ? "text" : "integers") + " and nothing else");
        }
        if (isInt && Arrays.stream(oneOf.integers()).anyMatch(value -> value != (int) value)) {
            throw new IllegalArgumentException(where + ": @OneOf has a value that is not an int");
        }
        List<String> values = isText
                ? Arrays.stream(oneOf.value()).map(Json::quote).toList()
                : Arrays.stream(oneOf.integers()).mapToObj(Long::toString).toList();
        if (new HashSet<>(values).size() != count) {
            throw new IllegalArgumentException(where + ": @OneOf lists each value only once");
        }
        return new ValueType.Literal(values);
    }

    private static ValueType integer(String where, Range range, boolean isInt) {
        long min = isInt ? Integer.MIN_VALUE : Long.MIN_VALUE;
        long max = isInt ? Integer.MAX_VALUE : Long.MAX_VALUE;
        if (range != null) {
            min = Math.max(min, range.min());
            max = Math.min(max, range.max());
        }
        if (min > max) {
            throw new IllegalArgumentException(where + ": no integer fits @Range");
        }
        return min == Long.MIN_VALUE && max == Long.MAX_VALUE
                ? ValueType.Scalar.INTEGER
                : new ValueType.Whole(min, max);
    }

    private static ValueType.Size size(String where, Length length) {
        if (length == null) {
            return ValueType.Size.ANY;
        }
        if (length.min() < 0 || length.min() > length.max()) {
            throw new IllegalArgumentException(where + ": no length fits @Length");
        }
        return new ValueType.Size(length.min(), length.max());
    }

    private ValueType plain(String where, Class<?> type) {
        ValueType.Scalar scalar = ValueType.SCALARS.get(type);
        if (scalar != null) {
            return scalar;
        }
        if (!type.isRecord() && !type.isEnum() && !isUnion(type)) {
            throw unknown(where, type);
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
        if (type.isEnum()) {
            return enumeration(where, type);
        }
        Named known = named.get(type);
        if (known != null) {
            ValueType target = known.ref().target();
            if (target != null) {
                return target;
            }
            used.add(known.ref());
            return known.ref();
        }
        var ref = new ValueType.Ref(type);
        named.put(type, new Named(where, ref));
        ValueType found = type.isRecord() ? struct(where, type) : union(where, type);
        ref.resolve(found);
        return found;
    }

    private static ValueType enumeration(String where, Class<?> type) {
        try {
            return new ValueType.Literal(
                    constants(type).keySet().stream().map(Json::quote).toList());
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException(where + ": " + invalid.getMessage(), invalid);
        }
    }

    private ValueType struct(String where, Class<?> type) {
        RecordComponent[] components = type.getRecordComponents();
        for (RecordComponent component : components) {
            Checks.text(where + "." + component.getName(), "a wire name", ValueType.wireName(component));
        }
        Arrays.sort(components, Comparator.comparing(ValueType::wireName, Checks.CODE_POINTS));
        var fields = new TreeMap<String, ValueType>(Checks.CODE_POINTS);
        for (RecordComponent component : components) {
            String at = where + "." + component.getName();
            String name = ValueType.wireName(component);
            if (fields.put(name, type(at, component.getGenericType(), component.getAnnotatedType())) != null) {
                throw new IllegalArgumentException(at + ": two components have the wire name " + name);
            }
        }
        return new ValueType.Struct(fields);
    }

    /** A union needs two options, so an interface with one record has the type of that record. */
    private ValueType union(String where, Class<?> type) {
        List<Class<?>> records;
        try {
            records = records(type);
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException(where + ": " + invalid.getMessage(), invalid);
        }
        var options = new ArrayList<ValueType>();
        records.forEach(record -> options.add(plain(where, record)));
        unions.add(new Sealed(where, records, options));
        return options.size() == 1 ? options.getFirst() : new ValueType.Union(options);
    }

    private static void distinct(Sealed union) {
        for (int i = 0; i < union.options().size(); i++) {
            for (int j = 0; j < i; j++) {
                if (Unions.ambiguous(union.options().get(j), union.options().get(i))) {
                    throw new IllegalArgumentException(union.where() + ": JSON cannot tell "
                            + union.records().get(j).getTypeName() + " from "
                            + union.records().get(i).getTypeName()
                            + ". Give both a field with different @OneOf values");
                }
            }
        }
    }

    /** Whether some value of the type ends. A path back to a reference makes no progress. */
    private static boolean finite(ValueType type, Set<ValueType.Ref> path) {
        return switch (type) {
            case ValueType.Ref ref -> {
                if (!path.add(ref)) {
                    yield false;
                }
                boolean ends = finite(ref.target(), path);
                path.remove(ref);
                yield ends;
            }
            case ValueType.Struct struct ->
                struct.fields().values().stream().allMatch(field -> finite(field, path));
            case ValueType.Union union -> union.options().stream().anyMatch(option -> finite(option, path));
            case ValueType.ListOf list -> list.size().min() == 0 || finite(list.item(), path);
            case ValueType.MapOf map -> map.size().min() == 0 || finite(map.value(), path);
            case ValueType.Scalar _, ValueType.Whole _, ValueType.Text _, ValueType.Literal _ -> true;
        };
    }

    private static IllegalArgumentException unknown(String where, Type type) {
        boolean raw = type == List.class || type == Map.class || type == Optional.class;
        String hint = raw
                ? " without its type arguments. Use it in a record component, or use an array for a list"
                : ". Use String, long, int, double, boolean, BigDecimal, Instant, Object, Void, an enum, a record,"
                        + " a sealed interface of records, or an array, List, Map or Optional of these";
        return new IllegalArgumentException(where + ": " + type.getTypeName() + " has no portable form" + hint);
    }
}
