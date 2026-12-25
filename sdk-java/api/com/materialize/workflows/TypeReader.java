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
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Derives the {@link ValueType} of one Java type.
 *
 * <p>A record or sealed interface inside itself becomes a reference. Components are read in the order of
 * their wire names, so which types become references does not depend on the order in the source.
 *
 * <p>An {@link Inline} record has the type of its component, and a {@link Tuple} record that of its
 * components in their order. An {@link Arguments} record is only valid as the class token itself.
 */
final class TypeReader {
    /** A record or sealed interface, whose reference has a target once it is read. */
    private record Named(String where, ValueType.Ref ref) {}

    private record Sealed(String where, List<Class<?>> records, List<ValueType> options) {}

    private record Present(String where, ValueType type) {}

    private final Map<Class<?>, Named> named = new HashMap<>();
    private final Set<ValueType.Ref> used = new LinkedHashSet<>();
    private final List<Sealed> unions = new ArrayList<>();

    /** The types inside each Optional, except a plain Object. */
    private final List<Present> optionals = new ArrayList<>();

    /** The inline records without a name that are being read since the last type with one. */
    private final Set<Class<?>> unnamed = new HashSet<>();

    /** The class token, which alone can be an argument list, or null. */
    private final Type token;

    private TypeReader(Type token) {
        this.token = token;
    }

    /** Reads a type. The annotated type is null for a class token. */
    static ValueType read(String where, Type type, AnnotatedType annotated) {
        var reader = new TypeReader(annotated == null ? type : null);
        ValueType found = reader.type(where, type, annotated);
        // These follow references, so they wait until every reference has its target.
        for (ValueType.Ref ref : reader.used) {
            if (!finite(ref, new HashSet<>())) {
                throw endless(reader.named.get(ref.type()).where(), ref.type());
            }
            if (!guarded(ref, new HashSet<>())) {
                throw invalid(
                        reader.named.get(ref.type()).where(),
                        ref.type(),
                        "is an option of itself. Put a record, List or Map in between");
            }
        }
        reader.optionals.forEach(TypeReader::present);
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
            ValueType.Scalar scalar = isInteger ? ValueType.Scalar.INTEGER : ValueType.SCALARS.get(type);
            if (!isInteger
                    && scalar != ValueType.Scalar.TEXT
                    && scalar != ValueType.Scalar.NUMBER
                    && scalar != ValueType.Scalar.BOOLEAN) {
                throw new IllegalArgumentException(where + ": @OneOf is for text, long, int, double and boolean");
            }
            if (length != null || range != null) {
                throw new IllegalArgumentException(where + ": @OneOf allows no other limit");
            }
            return literal(where, oneOf, scalar, isInt);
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
                // This rejects an inline record that is only itself, so the loop below ends.
                ValueType present = argument(where, generic, annotated, 0);
                Type declared = generic.getActualTypeArguments()[0];
                Type inner = declared;
                while (RecordForms.isInline(inner)) {
                    inner = ((Class<?>) inner).getRecordComponents()[0].getGenericType();
                }
                if (inner == Void.class
                        || inner == Object.class && inner != declared
                        || inner instanceof ParameterizedType nested && nested.getRawType() == Optional.class) {
                    throw nullable(where);
                }
                if (declared != Object.class) {
                    optionals.add(new Present(where, present));
                }
                yield new ValueType.Union(List.of(present, ValueType.Scalar.NULL));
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

    private static ValueType literal(String where, OneOf oneOf, ValueType.Scalar scalar, boolean isInt) {
        if (!Arrays.stream(oneOf.numbers()).allMatch(Double::isFinite)) {
            throw new IllegalArgumentException(where + ": @OneOf has a number that is not finite");
        }
        boolean[] booleans = oneOf.booleans();
        var given = new EnumMap<ValueType.Scalar, List<String>>(Map.of(
                ValueType.Scalar.TEXT, Arrays.stream(oneOf.value()).map(Json::quote).toList(),
                ValueType.Scalar.INTEGER, Arrays.stream(oneOf.integers()).mapToObj(Long::toString).toList(),
                ValueType.Scalar.NUMBER, Arrays.stream(oneOf.numbers()).mapToObj(ValueCodec::writeNumber).toList(),
                ValueType.Scalar.BOOLEAN,
                        IntStream.range(0, booleans.length).mapToObj(i -> String.valueOf(booleans[i])).toList()));
        List<String> values = given.remove(scalar);
        if (values.isEmpty() || !given.values().stream().allMatch(List::isEmpty)) {
            String needed = switch (scalar) {
                case TEXT -> "text";
                case INTEGER -> "integers";
                case NUMBER -> "numbers";
                default -> "booleans";
            };
            throw new IllegalArgumentException(where + ": @OneOf needs " + needed + " and nothing else");
        }
        if (isInt && Arrays.stream(oneOf.integers()).anyMatch(value -> value != (int) value)) {
            throw new IllegalArgumentException(where + ": @OneOf has a value that is not an int");
        }
        if (new HashSet<>(values).size() != values.size()) {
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
        boolean isInline = RecordForms.isInline(type);
        boolean isArguments = type.isAnnotationPresent(Arguments.class);
        boolean isTuple = type.isAnnotationPresent(Tuple.class);
        long forms = Stream.of(isInline, isArguments, isTuple).filter(form -> form).count();
        if (forms > (type.isRecord() ? 1 : 0)) {
            throw invalid(
                    where, type, "is invalid: @Inline, @Tuple and @Arguments are for records, which have one at most");
        }
        if (isArguments && (type != token || named.containsKey(type))) {
            throw invalid(where, type, "is an @Arguments record, a whole argument list and not a value inside a type");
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
        RecordComponent only = isInline ? only(where, type) : null;
        // One type has one name, so a record that only stands for another class has none of its own.
        if (isInline && only.getGenericType() instanceof Class<?> other && !other.isArray()) {
            if (!unnamed.add(type)) {
                throw endless(where, type);
            }
            ValueType found = component(where, only);
            unnamed.remove(type);
            return found;
        }
        var ref = new ValueType.Ref(type);
        named.put(type, new Named(where, ref));
        unnamed.clear();
        ValueType found;
        if (isInline) {
            found = component(where, only);
        } else if (isTuple) {
            found = tuple(where, type);
        } else {
            found = type.isRecord() ? struct(where, type, isArguments) : union(where, type);
        }
        ref.resolve(found);
        return found;
    }

    /** The component of an inline record. */
    private static RecordComponent only(String where, Class<?> type) {
        RecordComponent[] components = type.getRecordComponents();
        if (components.length != 1) {
            throw invalid(where, type, "needs exactly one component to be @Inline");
        }
        checkUnnamed(where, components[0]);
        return components[0];
    }

    private static void checkUnnamed(String where, RecordComponent component) {
        if (component.isAnnotationPresent(WireName.class)) {
            throw new IllegalArgumentException(where + "." + component.getName()
                    + ": a component without a name on the wire cannot have @WireName");
        }
    }

    private ValueType component(String where, RecordComponent component) {
        return type(where + "." + component.getName(), component.getGenericType(), component.getAnnotatedType());
    }

    private static ValueType enumeration(String where, Class<?> type) {
        try {
            return new ValueType.Literal(
                    constants(type).keySet().stream().map(Json::quote).toList());
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException(where + ": " + invalid.getMessage(), invalid);
        }
    }

    private ValueType struct(String where, Class<?> type, boolean isArguments) {
        RecordComponent[] components = type.getRecordComponents();
        for (RecordComponent component : components) {
            if (isArguments) {
                checkUnnamed(where, component);
            }
            Checks.text(where + "." + component.getName(), "a wire name", ValueType.wireName(component));
        }
        List<String> arguments =
                isArguments ? Arrays.stream(components).map(RecordComponent::getName).toList() : null;
        Arrays.sort(components, Comparator.comparing(ValueType::wireName, Checks.CODE_POINTS));
        var fields = new TreeMap<String, ValueType>(Checks.CODE_POINTS);
        for (RecordComponent component : components) {
            String name = ValueType.wireName(component);
            if (fields.put(name, component(where, component)) != null) {
                throw new IllegalArgumentException(
                        where + "." + component.getName() + ": two components have the wire name " + name);
            }
        }
        return new ValueType.Struct(fields, arguments);
    }

    /** The order of the elements is part of the type, so they are read in that order. */
    private ValueType tuple(String where, Class<?> type) {
        var items = new ArrayList<ValueType>();
        for (RecordComponent component : type.getRecordComponents()) {
            checkUnnamed(where, component);
            items.add(component(where, component));
        }
        return new ValueType.TupleOf(items);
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
        for (Class<?> record : records) {
            options.add(plain(where, record));
        }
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
                            + ". Give both a field with different @OneOf values, or use different kinds of JSON");
                }
            }
        }
    }

    /** An empty Optional is null, so no value inside it can be. This sees the options of a sealed interface. */
    private static void present(Present present) {
        for (ValueType option : ValueType.alternatives(present.type())) {
            if (option == ValueType.Scalar.NULL || option == ValueType.Scalar.JSON) {
                throw nullable(present.where());
            }
        }
    }

    /** Whether no path leads back to a reference through unions alone, which would never reach a value. */
    private static boolean guarded(ValueType type, Set<ValueType.Ref> path) {
        return switch (type) {
            case ValueType.Ref ref -> {
                if (!path.add(ref)) {
                    yield false;
                }
                boolean guarded = guarded(ref.target(), path);
                path.remove(ref);
                yield guarded;
            }
            case ValueType.Union union -> union.options().stream().allMatch(option -> guarded(option, path));
            default -> true;
        };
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
            case ValueType.TupleOf tuple -> tuple.items().stream().allMatch(item -> finite(item, path));
            case ValueType.ListOf list -> list.size().min() == 0 || finite(list.item(), path);
            case ValueType.MapOf map -> map.size().min() == 0 || finite(map.value(), path);
            case ValueType.Scalar _, ValueType.Whole _, ValueType.Text _, ValueType.Literal _ -> true;
        };
    }

    private static IllegalArgumentException invalid(String where, Class<?> type, String problem) {
        return new IllegalArgumentException(where + ": " + type.getTypeName() + " " + problem);
    }

    private static IllegalArgumentException nullable(String where) {
        return new IllegalArgumentException(where + ": an empty Optional is null, so its type cannot be null too");
    }

    private static IllegalArgumentException endless(String where, Class<?> type) {
        return invalid(where, type, "contains itself. Put an Optional, List or Map in between");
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
