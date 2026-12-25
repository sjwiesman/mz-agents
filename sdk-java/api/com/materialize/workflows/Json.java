package com.materialize.workflows;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadFeature;
import java.io.IOException;
import java.io.StringWriter;
import java.lang.reflect.Array;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.RecordComponent;
import java.lang.reflect.Type;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.function.Function;

/**
 * Converts between Java values and the JSON of docs/contracts.md. It reads any spelling, because a row
 * has the one that Materialize chose. It writes only the canonical one, which decides whether two calls
 * are equal.
 *
 * <p>It covers every {@link ValueType}. {@link ValueCodec} has the spelling of numbers, decimals and
 * timestamps, and {@link Unions} chooses the record of a sealed interface.
 *
 * <p>Values without a Java type, such as the state of an agent, stay text. {@link #members} and
 * {@link #items} take canonical text apart and keep the spelling of each part. {@link #object} and
 * {@link #array} put parts together.
 */
final class Json {
    /** The contract limits how deep lists and objects nest. */
    private static final int MAX_DEPTH = 100;

    private static final JsonFactory FACTORY = JsonFactory.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .build();

    /** The position is that of the constructor argument. */
    private record Part(int position, Method accessor, Type type, ValueType portable) {}

    /** The parts sort by wire name, and the constructor takes the components in their own order. */
    private record Shape(Constructor<?> constructor, SortedMap<String, Part> parts) {
        /** The parts in the order of the components, for an {@link Arguments} or {@link Tuple} record. */
        List<Part> arguments() {
            return parts.values().stream()
                    .sorted(Comparator.comparingInt(Part::position))
                    .toList();
        }

        /** The one part of an {@link Inline} record. */
        Part only() {
            return parts.firstEntry().getValue();
        }
    }

    /** An enum by its portable text, in both directions. */
    private record Constants(Map<String, Object> values, Map<Object, String> texts) {}

    private static final ClassValue<ValueType> TYPES = new ClassValue<>() {
        @Override
        protected ValueType computeValue(Class<?> type) {
            return ValueType.of(type.getTypeName(), type);
        }
    };

    private static final ClassValue<Shape> SHAPES = new ClassValue<>() {
        @Override
        protected Shape computeValue(Class<?> type) {
            RecordComponent[] components = type.getRecordComponents();
            var parts = new TreeMap<String, Part>(Checks.CODE_POINTS);
            for (int i = 0; i < components.length; i++) {
                RecordComponent component = components[i];
                String where = type.getTypeName() + "." + component.getName();
                parts.put(ValueType.wireName(component), new Part(
                        i,
                        component.getAccessor(),
                        component.getGenericType(),
                        ValueType.of(where, component.getAnnotatedType())));
            }
            Class<?>[] types =
                    Arrays.stream(components).map(RecordComponent::getType).toArray(Class<?>[]::new);
            try {
                return new Shape(type.getConstructor(types), parts);
            } catch (NoSuchMethodException hidden) {
                throw new IllegalArgumentException(type.getTypeName() + " needs a public constructor", hidden);
            }
        }
    };

    private static final ClassValue<Constants> CONSTANTS = new ClassValue<>() {
        @Override
        protected Constants computeValue(Class<?> type) {
            var values = TypeReader.constants(type);
            var texts = new IdentityHashMap<Object, String>();
            values.forEach((text, constant) -> texts.put(constant, text));
            return new Constants(values, texts);
        }
    };

    private Json() {}

    /** Reads one value. JSON null is null for {@code Void} and {@code Object}, and an error for other types. */
    static <T> T read(String text, Class<T> type) {
        return read(text, type, false);
    }

    /** Reads an array with the one input, or with the components of an {@link Arguments} record. */
    static <T> T readArguments(String text, Class<T> type) {
        return read(text, type, true);
    }

    static String write(Object value, Class<?> type) {
        var out = new StringBuilder();
        write(out, value, type, ValueType.value(TYPES.get(type)));
        return out.toString();
    }

    /** Writes the array that {@link #readArguments} reads. */
    static String writeArguments(Object input, Class<?> type) {
        if (!ValueType.isArguments(TYPES.get(type))) {
            return array(write(input, type));
        }
        if (input == null) {
            throw new IllegalArgumentException("null is not a " + type.getTypeName());
        }
        var out = new StringBuilder();
        positional(out, input, type);
        return out.toString();
    }

    /** Writes the components of a record as an array. */
    private static void positional(StringBuilder out, Object value, Class<?> type) {
        out.append('[');
        String separator = "";
        for (Part part : SHAPES.get(type).arguments()) {
            out.append(separator);
            write(out, get(value, part.accessor()), part.type(), part.portable());
            separator = ",";
        }
        out.append(']');
    }

    @SuppressWarnings("unchecked") // `value` returns an instance of the type, or the box of a primitive type.
    private static <T> T read(String text, Class<T> type, boolean arguments) {
        return (T) read(text, type, TYPES.get(type), arguments);
    }

    private static Object read(String text, Type type, ValueType portable, boolean arguments) {
        try (JsonParser in = FACTORY.createParser(text)) {
            in.nextToken();
            Object value = arguments ? arguments(in, type, portable) : value(in, type, ValueType.value(portable));
            if (in.nextToken() != null) {
                throw mismatch(in, type);
            }
            return value;
        } catch (IOException malformed) {
            throw new IllegalArgumentException("invalid JSON for " + type.getTypeName(), malformed);
        }
    }

    /** Reads the whole array. A missing argument fails, because the end of the array is not a value. */
    private static Object arguments(JsonParser in, Type type, ValueType portable) throws IOException {
        if (ValueType.isArguments(portable)) {
            return positional(in, raw(type));
        }
        expect(in, JsonToken.START_ARRAY, type);
        in.nextToken();
        Object input = value(in, type, portable);
        in.nextToken();
        expect(in, JsonToken.END_ARRAY, type);
        return input;
    }

    /** Reads an array with exactly the components of a record. */
    private static Object positional(JsonParser in, Class<?> type) throws IOException {
        expect(in, JsonToken.START_ARRAY, type);
        Shape shape = SHAPES.get(type);
        var components = new Object[shape.parts().size()];
        for (Part part : shape.arguments()) {
            in.nextToken();
            components[part.position()] = value(in, part.type(), part.portable());
        }
        in.nextToken();
        expect(in, JsonToken.END_ARRAY, type);
        return construct(shape, components);
    }

    /** Reads the value at the current token, and leaves the parser at its last token. */
    private static Object value(JsonParser in, Type declared, ValueType portable) throws IOException {
        Type type = form(declared);
        if (raw(type) == Optional.class) {
            return in.currentToken() == JsonToken.VALUE_NULL
                    ? Optional.empty()
                    : Optional.ofNullable(value(in, argument(type, 0), present(portable)));
        }
        if (RecordForms.isInline(type)) {
            Shape shape = SHAPES.get(raw(type));
            Part only = shape.only();
            return construct(shape, new Object[] {value(in, only.type(), only.portable())});
        }
        return switch (portable) {
            case ValueType.Ref ref -> value(in, type, ref.target());
            case ValueType.Scalar scalar -> scalar(in, type, scalar);
            case ValueType.Whole whole -> {
                expect(in, JsonToken.VALUE_NUMBER_INT, type);
                long value = in.getLongValue();
                yield integer(type, limited(in, whole, whole.holds(value), value));
            }
            case ValueType.Text text -> {
                expect(in, JsonToken.VALUE_STRING, type);
                String value = in.getText();
                yield limited(in, text, text.holds(value), value);
            }
            case ValueType.Literal literal -> literal(in, type, literal);
            case ValueType.ListOf list -> list(in, type, list);
            case ValueType.TupleOf _ -> positional(in, record(type));
            case ValueType.MapOf map -> map(in, type, map);
            case ValueType.Struct _ -> struct(in, record(type));
            case ValueType.Union union -> union(in, raw(type), union);
        };
    }

    private static Object scalar(JsonParser in, Type type, ValueType.Scalar scalar) throws IOException {
        return switch (scalar) {
            case TEXT -> {
                expect(in, JsonToken.VALUE_STRING, type);
                yield in.getText();
            }
            case INTEGER -> {
                expect(in, JsonToken.VALUE_NUMBER_INT, type);
                yield in.getLongValue();
            }
            case BOOLEAN -> {
                if (in.currentToken() != JsonToken.VALUE_TRUE && in.currentToken() != JsonToken.VALUE_FALSE) {
                    throw mismatch(in, type);
                }
                yield in.getBooleanValue();
            }
            case NUMBER -> {
                if (!isNumber(in)) {
                    throw mismatch(in, type);
                }
                yield decoded(in, ValueCodec::readNumber);
            }
            case DECIMAL -> {
                if (isNumber(in)) {
                    yield decoded(in, ValueCodec::readDecimalNumber);
                }
                expect(in, JsonToken.VALUE_STRING, type);
                yield decoded(in, ValueCodec::readDecimal);
            }
            case TIMESTAMP -> {
                expect(in, JsonToken.VALUE_STRING, type);
                yield decoded(in, ValueCodec::readTimestamp);
            }
            case JSON -> any(in);
            case NULL -> {
                expect(in, JsonToken.VALUE_NULL, type);
                yield null;
            }
        };
    }

    private static boolean isNumber(JsonParser in) {
        return in.currentToken() != null && in.currentToken().isNumeric();
    }

    /** Adds the place to what the codec says. */
    private static Object decoded(JsonParser in, Function<String, ?> codec) throws IOException {
        String text = in.getText();
        try {
            return codec.apply(text);
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException(invalid.getMessage() + " at " + place(in));
        }
    }

    private static <T> T limited(JsonParser in, ValueType type, boolean holds, T value) {
        if (!holds) {
            throw new IllegalArgumentException("expected " + expected(type) + " at " + place(in));
        }
        return value;
    }

    /** The portable type of an int has its limits, so the cast loses nothing. */
    private static Object integer(Type type, long value) {
        if (type == int.class || type == Integer.class) {
            return (int) value;
        }
        return value;
    }

    private static Object literal(JsonParser in, Type type, ValueType.Literal literal) throws IOException {
        if (literal.isText()) {
            expect(in, JsonToken.VALUE_STRING, type);
            String text = in.getText();
            limited(in, literal, Checks.unicode(text) && literal.values().contains(quote(text)), text);
            return raw(type).isEnum() ? CONSTANTS.get(raw(type)).values().get(text) : text;
        }
        Object value = scalar(in, type, literal.scalar());
        limited(in, literal, literal.values().contains(literal(value)), value);
        return value instanceof Long whole ? integer(type, whole) : value;
    }

    /** The canonical text of a value that {@link OneOf} can list. */
    private static String literal(Object value) {
        return switch (value) {
            case String text -> quote(text);
            case Double number -> ValueCodec.writeNumber(number);
            default -> value.toString();
        };
    }

    private static Object list(JsonParser in, Type type, ValueType.ListOf list) throws IOException {
        expect(in, JsonToken.START_ARRAY, type);
        Type itemType = itemType(type);
        var items = new ArrayList<Object>();
        while (in.nextToken() != JsonToken.END_ARRAY) {
            items.add(value(in, itemType, list.item()));
        }
        limited(in, list, list.size().holds(items.size()), items);
        if (!raw(type).isArray()) {
            return Collections.unmodifiableList(items);
        }
        Object array = Array.newInstance(raw(type).getComponentType(), items.size());
        for (int i = 0; i < items.size(); i++) {
            Array.set(array, i, items.get(i));
        }
        return array;
    }

    private static Object map(JsonParser in, Type type, ValueType.MapOf map) throws IOException {
        expect(in, JsonToken.START_OBJECT, type);
        var values = new LinkedHashMap<String, Object>();
        while (in.nextToken() != JsonToken.END_OBJECT) {
            String key = in.currentName();
            limited(in, map.key(), holds(map.key(), key), key);
            in.nextToken();
            values.put(key, value(in, argument(type, 1), map.value()));
        }
        limited(in, map, map.size().holds(values.size()), values);
        return Collections.unmodifiableMap(values);
    }

    /** Whether the key of a map is within the limits of its type, which is some kind of text. */
    private static boolean holds(ValueType type, String key) {
        return switch (type) {
            case ValueType.Text text -> text.holds(key);
            case ValueType.Literal literal -> Checks.unicode(key) && literal.values().contains(quote(key));
            default -> true;
        };
    }

    /** A value without a declared type: a String, Long, Double, Boolean, List, Map or null. */
    private static Object any(JsonParser in) throws IOException {
        return switch (in.currentToken()) {
            case VALUE_NULL -> null;
            case VALUE_STRING -> in.getText();
            case VALUE_TRUE, VALUE_FALSE -> in.getBooleanValue();
            case VALUE_NUMBER_INT -> in.getLongValue();
            case VALUE_NUMBER_FLOAT -> decoded(in, ValueCodec::readNumber);
            case START_ARRAY -> {
                var items = new ArrayList<Object>();
                while (in.nextToken() != JsonToken.END_ARRAY) {
                    items.add(any(in));
                }
                yield Collections.unmodifiableList(items);
            }
            case START_OBJECT -> {
                var values = new LinkedHashMap<String, Object>();
                while (in.nextToken() != JsonToken.END_OBJECT) {
                    String key = in.currentName();
                    in.nextToken();
                    values.put(key, any(in));
                }
                yield Collections.unmodifiableMap(values);
            }
            case null, default -> throw mismatch(in, Object.class);
        };
    }

    private static Object struct(JsonParser in, Class<?> type) throws IOException {
        expect(in, JsonToken.START_OBJECT, type);
        Shape shape = SHAPES.get(type);
        var components = new Object[shape.parts().size()];
        var found = new boolean[components.length];
        while (in.nextToken() != JsonToken.END_OBJECT) {
            Part part = shape.parts().get(in.currentName());
            in.nextToken();
            if (part == null) {
                // A row can have columns that the record leaves out.
                in.skipChildren();
            } else {
                components[part.position()] = value(in, part.type(), part.portable());
                found[part.position()] = true;
            }
        }
        shape.parts().forEach((name, part) -> {
            if (!found[part.position()]) {
                throw new IllegalArgumentException(type.getTypeName() + " needs the field " + name);
            }
        });
        return construct(shape, components);
    }

    private static Object construct(Shape shape, Object[] components) {
        try {
            return shape.constructor().newInstance(components);
        } catch (InvocationTargetException failed) {
            String type = shape.constructor().getDeclaringClass().getTypeName();
            throw new IllegalArgumentException(type + " rejects its fields", failed.getCause());
        } catch (ReflectiveOperationException inaccessible) {
            throw new IllegalStateException(inaccessible);
        }
    }

    /** Copies the value, because the choice of a record needs all its fields or elements. */
    private static Object union(JsonParser in, Class<?> type, ValueType.Union union) throws IOException {
        if (union.options().stream().allMatch(option -> ValueType.resolve(option) instanceof ValueType.Struct)) {
            expect(in, JsonToken.START_OBJECT, type);
        } else if (in.currentToken() == null || in.currentToken().isStructEnd()) {
            throw mismatch(in, type);
        }
        String place = place(in);
        var copy = new StringWriter();
        try (var out = FACTORY.createGenerator(copy)) {
            int depth = 0;
            do {
                JsonToken token = in.currentToken();
                if (token.isNumeric()) {
                    // Preserve both decimal precision and the sign of zero.
                    out.writeNumber(in.getText());
                } else {
                    out.copyCurrentEvent(in);
                }
                if (token.isStructStart()) depth++;
                if (token.isStructEnd()) depth--;
            } while (depth > 0 && in.nextToken() != null);
        }
        int option = Unions.pick(union.options(), copy.toString());
        if (option < 0) {
            throw new IllegalArgumentException("no record of " + type.getTypeName() + " has "
                    + (copy.toString().startsWith("{") ? "these fields" : "this value") + " at " + place);
        }
        Class<?> record = TypeReader.records(type).get(option);
        try {
            return read(copy.toString(), record, union.options().get(option), false);
        } catch (IllegalArgumentException invalid) {
            // The place in the message starts at this value.
            throw place.isEmpty()
                    ? invalid
                    : new IllegalArgumentException(invalid.getMessage() + " in " + place, invalid.getCause());
        }
    }

    private static Class<?> raw(Type type) {
        return (Class<?>) (type instanceof ParameterizedType generic ? generic.getRawType() : type);
    }

    private static Type argument(Type type, int index) {
        return ((ParameterizedType) type).getActualTypeArguments()[index];
    }

    private static Type itemType(Type list) {
        return raw(list).isArray() ? raw(list).getComponentType() : argument(list, 0);
    }

    /** The type of an {@code Optional} that is not empty. */
    private static ValueType present(ValueType optional) {
        return ((ValueType.Union) optional).options().getFirst();
    }

    /** A sealed interface whose only record is inline has the form of that record. */
    private static Type form(Type type) {
        if (raw(type).isInterface() && raw(type).isSealed()) {
            var records = TypeReader.records(raw(type));
            if (records.size() == 1 && RecordForms.isInline(records.getFirst())) {
                return records.getFirst();
            }
        }
        return type;
    }

    /** A sealed interface with one record has the type of that record. */
    private static Class<?> record(Type type) {
        Class<?> raw = raw(type);
        return raw.isRecord() ? raw : TypeReader.records(raw).getFirst();
    }

    private static void write(StringBuilder out, Object value, Type declared, ValueType portable) {
        Type type = form(declared);
        if (raw(type) == Optional.class && value != null) {
            Object inner = ((Optional<?>) value).orElse(null);
            if (inner == null) {
                out.append("null");
            } else {
                write(out, inner, argument(type, 0), present(portable));
            }
            return;
        }
        if (RecordForms.isInline(type) && value != null) {
            Part only = SHAPES.get(raw(type)).only();
            write(out, get(value, only.accessor()), only.type(), only.portable());
            return;
        }
        if (portable == ValueType.Scalar.JSON && !RecordForms.isInline(type)) {
            any(out, value, 0);
            return;
        }
        if (value == null) {
            if (portable != ValueType.Scalar.NULL) {
                throw new IllegalArgumentException("null is not a " + type.getTypeName());
            }
            out.append("null");
            return;
        }
        switch (portable) {
            case ValueType.Ref ref -> write(out, value, type, ref.target());
            case ValueType.Scalar scalar -> {
                switch (scalar) {
                    case TEXT -> quote(out, (String) value);
                    case INTEGER, BOOLEAN -> out.append(value);
                    case NUMBER -> out.append(ValueCodec.writeNumber((Double) value));
                    case DECIMAL -> quote(out, ValueCodec.writeDecimal((BigDecimal) value));
                    case TIMESTAMP -> quote(out, ValueCodec.writeTimestamp((Instant) value));
                    case JSON, NULL -> throw new AssertionError(scalar);
                }
            }
            case ValueType.Whole whole -> {
                limit(whole, whole.holds(((Number) value).longValue()));
                out.append(value);
            }
            case ValueType.Text text -> {
                limit(text, text.holds((String) value));
                quote(out, (String) value);
            }
            case ValueType.Literal literal -> {
                String json;
                if (raw(type).isEnum()) {
                    json = quote(CONSTANTS.get(raw(type)).texts().get(value));
                } else {
                    json = literal(value);
                }
                limit(literal, literal.values().contains(json));
                out.append(json);
            }
            case ValueType.ListOf list -> {
                boolean isArray = raw(type).isArray();
                int size = isArray ? Array.getLength(value) : ((List<?>) value).size();
                limit(list, list.size().holds(size));
                out.append('[');
                for (int i = 0; i < size; i++) {
                    if (i > 0) {
                        out.append(',');
                    }
                    Object item = isArray ? Array.get(value, i) : ((List<?>) value).get(i);
                    write(out, item, itemType(type), list.item());
                }
                out.append(']');
            }
            case ValueType.MapOf map -> {
                var entries = sorted((Map<?, ?>) value);
                limit(map, map.size().holds(entries.size()));
                String separator = "{";
                for (var entry : entries.entrySet()) {
                    limit(map.key(), holds(map.key(), entry.getKey()));
                    out.append(separator);
                    quote(out, entry.getKey());
                    out.append(':');
                    write(out, entry.getValue(), argument(type, 1), map.value());
                    separator = ",";
                }
                out.append(entries.isEmpty() ? "{}" : "}");
            }
            case ValueType.TupleOf _ -> positional(out, value, record(type));
            // The class of the value is one of the records, which has its own form.
            case ValueType.Union _ -> write(out, value, value.getClass(), TYPES.get(value.getClass()));
            case ValueType.Struct _ -> {
                String separator = "{";
                for (var field : SHAPES.get(value.getClass()).parts().entrySet()) {
                    Part part = field.getValue();
                    out.append(separator);
                    quote(out, field.getKey());
                    out.append(':');
                    write(out, get(value, part.accessor()), part.type(), part.portable());
                    separator = ",";
                }
                out.append(separator.equals("{") ? "{}" : "}");
            }
        }
    }

    /** Writes a value by its class. Beyond what reading returns, that can be any type with a portable form. */
    private static void any(StringBuilder out, Object value, int depth) {
        if (depth > MAX_DEPTH) {
            throw new IllegalArgumentException("a value has at most " + MAX_DEPTH + " levels");
        }
        switch (value) {
            case null -> out.append("null");
            case Optional<?> optional -> any(out, optional.orElse(null), depth);
            case List<?> list -> {
                out.append('[');
                String separator = "";
                for (Object item : list) {
                    out.append(separator);
                    any(out, item, depth + 1);
                    separator = ",";
                }
                out.append(']');
            }
            case Map<?, ?> map -> {
                out.append('{');
                String separator = "";
                for (var entry : sorted(map).entrySet()) {
                    out.append(separator);
                    quote(out, entry.getKey());
                    out.append(':');
                    any(out, entry.getValue(), depth + 1);
                    separator = ",";
                }
                out.append('}');
            }
            default -> {
                // The class of a constant with a body is not the enum.
                Class<?> type = value instanceof Enum<?> constant ? constant.getDeclaringClass() : value.getClass();
                if (type == Object.class) {
                    throw new IllegalArgumentException("a plain Object has no portable form");
                }
                write(out, value, type, ValueType.value(TYPES.get(type)));
            }
        }
    }

    private static SortedMap<String, Object> sorted(Map<?, ?> map) {
        var sorted = new TreeMap<String, Object>(Checks.CODE_POINTS);
        map.forEach((key, value) -> {
            // Text that is not valid Unicode has no order of its own, so another key could replace it.
            if (!(key instanceof String text) || !Checks.unicode(text)) {
                throw new IllegalArgumentException("the keys of a map are valid Unicode text");
            }
            sorted.put(text, value);
        });
        return sorted;
    }

    private static void limit(ValueType type, boolean holds) {
        if (!holds) {
            throw new IllegalArgumentException("expected " + expected(type));
        }
    }

    private static Object get(Object value, Method accessor) {
        try {
            return accessor.invoke(value);
        } catch (InvocationTargetException failed) {
            throw new IllegalArgumentException(accessor + " failed", failed.getCause());
        } catch (IllegalAccessException inaccessible) {
            throw new IllegalStateException(inaccessible);
        }
    }

    /** Joins names and canonical values, which alternate. The result is canonical if the names are in order. */
    static String object(String... members) {
        var out = new StringBuilder("{");
        for (int i = 0; i < members.length; i += 2) {
            if (i > 0) {
                out.append(',');
            }
            quote(out, members[i]);
            out.append(':').append(members[i + 1]);
        }
        return out.append('}').toString();
    }

    static String array(String... items) {
        return "[" + String.join(",", items) + "]";
    }

    /** The text of each value in the canonical text of an object, by name. */
    static Map<String, String> members(String object) {
        var members = new LinkedHashMap<String, String>();
        for (int at = 1; at < object.length() - 1; ) {
            int colon = end(object, at);
            int end = end(object, colon + 1);
            members.put(text(object.substring(at, colon)), object.substring(colon + 1, end));
            at = end + 1;
        }
        return members;
    }

    /** The text of each value in the canonical text of an array. */
    static List<String> items(String array) {
        var items = new ArrayList<String>();
        for (int at = 1; at < array.length() - 1; ) {
            int end = end(array, at);
            items.add(array.substring(at, end));
            at = end + 1;
        }
        return items;
    }

    /** Where the value that starts here ends. */
    private static int end(String json, int at) {
        int depth = 0;
        do {
            switch (json.charAt(at)) {
                case '{', '[' -> depth++;
                case '}', ']' -> depth--;
                case '"' -> {
                    at++;
                    while (json.charAt(at) != '"') {
                        at += json.charAt(at) == '\\' ? 2 : 1;
                    }
                }
                default -> {}
            }
            at++;
        } while (at < json.length() && (depth > 0 || ",:}]".indexOf(json.charAt(at)) < 0));
        return at;
    }

    /** Returns the text if it is one JSON value in any spelling. */
    static String valid(String json) {
        try (JsonParser in = FACTORY.createParser(json)) {
            if (in.nextToken() != null) {
                in.skipChildren();
                if (in.nextToken() == null) {
                    return json;
                }
            }
        } catch (IOException malformed) {
            throw new IllegalArgumentException("invalid JSON", malformed);
        }
        throw new IllegalArgumentException("expected one JSON value");
    }

    /**
     * The JSON Schema of a type, as a model gets it. The type itself is written out even if it is recursive,
     * because models want an object there and not a reference.
     */
    static String schema(ValueType type) {
        var definitions = new Definitions(ValueType.value(type));
        String root = schemaBody(ValueType.resolve(type), definitions);
        if (definitions.types().isEmpty()) {
            return root;
        }
        var types = new ArrayList<String>();
        definitions.types().forEach((name, of) -> types.addAll(List.of(name, schemaBody(of, definitions))));
        // The name sorts before every keyword.
        return "{\"$defs\":" + object(types.toArray(String[]::new)) + "," + root.substring(1);
    }

    private static String schema(ValueType type, Definitions definitions) {
        String name = definitions.name(type);
        return name == null ? schemaBody(type, definitions) : object("$ref", quote("#/$defs/" + name));
    }

    private static String schemaBody(ValueType type, Definitions definitions) {
        var out = new ArrayList<String>();
        switch (type) {
            case ValueType.Struct struct -> {
                var properties = new ArrayList<String>();
                struct.fields().forEach((name, field) ->
                        properties.addAll(List.of(name, schema(field, definitions))));
                String[] required = struct.fields().keySet().stream().map(Json::quote).toArray(String[]::new);
                out.addAll(List.of(
                        "additionalProperties", "false",
                        "properties", object(properties.toArray(String[]::new)),
                        "required", array(required),
                        "type", "\"object\""));
            }
            case ValueType.Scalar scalar -> {
                switch (scalar) {
                    case TEXT -> out.addAll(List.of("type", "\"string\""));
                    case INTEGER -> out.addAll(List.of("type", "\"integer\""));
                    case NUMBER -> out.addAll(List.of("type", "\"number\""));
                    case BOOLEAN -> out.addAll(List.of("type", "\"boolean\""));
                    case DECIMAL ->
                        out.addAll(List.of("pattern", quote(ValueCodec.DECIMAL.pattern()), "type", "\"string\""));
                    case TIMESTAMP -> out.addAll(List.of("format", "\"date-time\"", "type", "\"string\""));
                    case NULL -> out.addAll(List.of("type", "\"null\""));
                    case JSON -> {} // An empty schema accepts everything.
                }
            }
            case ValueType.Whole whole -> {
                if (whole.max() != Long.MAX_VALUE) {
                    out.addAll(List.of("maximum", Long.toString(whole.max())));
                }
                if (whole.min() != Long.MIN_VALUE) {
                    out.addAll(List.of("minimum", Long.toString(whole.min())));
                }
                out.addAll(List.of("type", "\"integer\""));
            }
            case ValueType.Text text -> {
                sizes(out, "Length", text.size());
                out.addAll(List.of("type", "\"string\""));
            }
            case ValueType.Literal literal -> out.addAll(List.of(
                    "enum", array(literal.values().toArray(String[]::new)),
                    "type", switch (literal.scalar()) {
                        case TEXT -> "\"string\"";
                        case INTEGER -> "\"integer\"";
                        case NUMBER -> "\"number\"";
                        default -> "\"boolean\"";
                    }));
            case ValueType.ListOf list -> {
                out.addAll(List.of("items", schema(list.item(), definitions)));
                sizes(out, "Items", list.size());
                out.addAll(List.of("type", "\"array\""));
            }
            case ValueType.TupleOf(var items) -> {
                String size = Integer.toString(items.size());
                out.addAll(List.of("maxItems", size, "minItems", size));
                // JSON Schema does not allow an empty list of elements.
                if (!items.isEmpty()) {
                    String[] elements =
                            items.stream().map(item -> schema(item, definitions)).toArray(String[]::new);
                    out.addAll(List.of("prefixItems", array(elements)));
                }
                out.addAll(List.of("type", "\"array\""));
            }
            case ValueType.MapOf map -> {
                out.addAll(List.of("additionalProperties", schema(map.value(), definitions)));
                sizes(out, "Properties", map.size());
                if (map.key() != ValueType.Scalar.TEXT) {
                    out.addAll(List.of("propertyNames", schema(map.key(), definitions)));
                }
                out.addAll(List.of("type", "\"object\""));
            }
            case ValueType.Union union -> {
                String[] options = union.options().stream()
                        .map(option -> schema(option, definitions))
                        .toArray(String[]::new);
                out.addAll(List.of("anyOf", array(options)));
            }
            case ValueType.Ref ref -> throw new AssertionError(ref);
        }
        return object(out.toArray(String[]::new));
    }

    private static void sizes(List<String> out, String what, ValueType.Size size) {
        if (size.hasMax()) {
            out.addAll(List.of("max" + what, Integer.toString(size.max())));
        }
        if (size.min() > 0) {
            out.addAll(List.of("min" + what, Integer.toString(size.min())));
        }
    }

    /** Says in words for a model why canonical text does not have a type. The list is empty if it does. */
    static List<String> problems(String json, ValueType type) {
        var problems = new ArrayList<String>();
        problems(problems, "", json, type);
        return problems;
    }

    private static void problems(List<String> problems, String at, String json, ValueType type) {
        String prefix = at.isEmpty() ? "" : at + ".";
        boolean fits = switch (type) {
            case ValueType.Ref ref -> {
                problems(problems, at, json, ref.target());
                yield true;
            }
            case ValueType.Struct struct -> {
                if (!json.startsWith("{")) {
                    yield false;
                }
                var members = members(json);
                struct.fields().forEach((name, field) -> {
                    String value = members.remove(name);
                    if (value == null) {
                        problems.add(prefix + name + ": this field is required");
                    } else {
                        problems(problems, prefix + name, value, field);
                    }
                });
                members.keySet().forEach(name -> problems.add(prefix + name + ": there is no such field"));
                yield true;
            }
            case ValueType.Union union -> {
                ValueType option = option(union, json);
                if (option != null) {
                    problems(problems, at, json, option);
                }
                yield option != null;
            }
            case ValueType.ListOf list -> {
                if (!json.startsWith("[")) {
                    yield false;
                }
                var items = items(json);
                for (int i = 0; i < items.size(); i++) {
                    problems(problems, at + "[" + i + "]", items.get(i), list.item());
                }
                yield list.size().holds(items.size());
            }
            case ValueType.TupleOf(var types) -> {
                var items = json.startsWith("[") ? items(json) : null;
                if (items == null || items.size() != types.size()) {
                    yield false;
                }
                for (int i = 0; i < items.size(); i++) {
                    problems(problems, at + "[" + i + "]", items.get(i), types.get(i));
                }
                yield true;
            }
            case ValueType.MapOf map -> {
                if (!json.startsWith("{")) {
                    yield false;
                }
                var members = members(json);
                members.forEach((key, value) -> {
                    if (!holds(map.key(), key)) {
                        problems.add(prefix + key + ": the name must be " + expected(map.key()));
                    }
                    problems(problems, prefix + key, value, map.value());
                });
                yield map.size().holds(members.size());
            }
            case ValueType.Whole whole -> isLong(json) && whole.holds(Long.parseLong(json));
            case ValueType.Text text -> json.startsWith("\"") && text.holds(text(json));
            case ValueType.Literal literal -> Unions.admits(literal, json);
            case ValueType.Scalar scalar ->
                switch (scalar) {
                    case TEXT -> json.startsWith("\"");
                    case INTEGER -> isLong(json);
                    case BOOLEAN -> json.equals("true") || json.equals("false");
                    case NUMBER -> reads(json, Double.class);
                    // A number has passed through a float by now, so only text still has every digit.
                    case DECIMAL -> json.startsWith("\"") && reads(json, BigDecimal.class);
                    case TIMESTAMP -> reads(json, Instant.class);
                    case JSON -> true;
                    case NULL -> json.equals("null");
                };
        };
        if (!fits) {
            problems.add((at.isEmpty() ? "value" : at) + ": expected " + expected(type));
        }
    }

    /** The option that a value has, or the only one that it could be meant for. Otherwise null. */
    private static ValueType option(ValueType.Union union, String json) {
        int picked = Unions.pick(union.options(), json);
        if (picked >= 0) {
            return union.options().get(picked);
        }
        // A wrong value in an Optional is better explained by its type than by the choice.
        var others = union.options().stream()
                .filter(option -> option != ValueType.Scalar.NULL)
                .toList();
        return others.size() == 1 ? others.getFirst() : null;
    }

    /** The values of a type in words, which complete "expected". */
    private static String expected(ValueType type) {
        return switch (type) {
            case ValueType.Ref ref -> expected(ref.target());
            case ValueType.Struct _ -> "an object";
            case ValueType.Union union -> {
                var forms = new ArrayList<String>();
                for (ValueType option : union.options()) {
                    forms.add(ValueType.resolve(option) instanceof ValueType.Struct struct
                            ? "an object with the fields " + struct.fields().entrySet().stream()
                                    .map(field -> field.getValue() instanceof ValueType.Literal literal
                                            ? field.getKey() + " (" + String.join(" or ", literal.values()) + ")"
                                            : field.getKey())
                                    .toList()
                            : expected(option));
                }
                yield String.join(", or ", forms);
            }
            case ValueType.ListOf list -> "a list" + sized(list.size(), "items");
            case ValueType.TupleOf(var items) -> "a list of exactly " + items.size() + " items";
            case ValueType.MapOf map -> "an object" + sized(map.size(), "fields");
            case ValueType.Whole whole -> "an integer from " + whole.min() + " to " + whole.max();
            case ValueType.Text text -> "text" + sized(text.size(), "characters");
            case ValueType.Literal literal -> "one of " + String.join(", ", literal.values());
            case ValueType.Scalar scalar ->
                switch (scalar) {
                    case TEXT -> "text";
                    case INTEGER -> "an integer of at most 64 bits";
                    case BOOLEAN -> "true or false";
                    case NUMBER -> "a number that a 64-bit float can hold";
                    case DECIMAL -> "a decimal as text without an exponent, such as \"1.50\"";
                    case TIMESTAMP ->
                        "a time as text with an offset and at most microseconds, such as \"2026-12-24T09:30:00Z\"";
                    case JSON -> "any value";
                    case NULL -> "null";
                };
        };
    }

    private static String sized(ValueType.Size size, String what) {
        if (size.equals(ValueType.Size.ANY)) {
            return "";
        }
        return size.hasMax()
                ? " of " + size.min() + " to " + size.max() + " " + what
                : " of at least " + size.min() + " " + what;
    }

    private static boolean isLong(String json) {
        try {
            Long.parseLong(json);
            return true;
        } catch (NumberFormatException other) {
            return false;
        }
    }

    private static boolean reads(String json, Class<?> type) {
        try {
            read(json, type);
            return true;
        } catch (IllegalArgumentException other) {
            return false;
        }
    }

    /** The text that a JSON string stands for. */
    static String text(String json) {
        return read(json, String.class);
    }

    static String quote(String text) {
        var out = new StringBuilder();
        quote(out, text);
        return out.toString();
    }

    /** Writes text with the escapes of the contract, whose hex digits are lowercase. */
    static void quote(StringBuilder out, String text) {
        if (!Checks.unicode(text)) {
            throw new IllegalArgumentException("text is valid Unicode");
        }
        out.append('"');
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            switch (c) {
                case '"', '\\' -> out.append('\\').append(c);
                case '\b' -> out.append("\\b");
                case '\f' -> out.append("\\f");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < ' ') {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        out.append('"');
    }

    private static void expect(JsonParser in, JsonToken token, Type type) {
        if (in.currentToken() != token) {
            throw mismatch(in, type);
        }
    }

    /** Names the place and not the value, which can be private. */
    private static IllegalArgumentException mismatch(JsonParser in, Type type) {
        return new IllegalArgumentException(
                "expected " + type.getTypeName() + " and not " + in.currentToken() + " at " + place(in));
    }

    private static String place(JsonParser in) {
        return in.getParsingContext().pathAsPointer().toString();
    }
}
