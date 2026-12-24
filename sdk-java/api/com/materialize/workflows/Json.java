package com.materialize.workflows;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadFeature;
import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.RecordComponent;
import java.util.Arrays;
import java.util.Map;
import java.util.TreeMap;

/**
 * Converts between Java values and the JSON of docs/contracts.md. It reads any spelling, because a row
 * has the one that Materialize chose. It writes only the canonical one, which decides whether two calls
 * are equal.
 *
 * <p>It covers text, integers, booleans and records of these. {@link #check} finds other types before a
 * worker connects.
 */
final class Json {
    private static final JsonFactory FACTORY = JsonFactory.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .build();

    /** The accessors sort by wire name, and the constructor takes the components in their own order. */
    private record Shape(Constructor<?> constructor, Map<String, Integer> positions, Map<String, Method> accessors) {}

    private static final ClassValue<Shape> SHAPES = new ClassValue<>() {
        @Override
        protected Shape computeValue(Class<?> type) {
            RecordComponent[] components = type.getRecordComponents();
            var positions = new TreeMap<String, Integer>(Checks.CODE_POINTS);
            var accessors = new TreeMap<String, Method>(Checks.CODE_POINTS);
            for (int i = 0; i < components.length; i++) {
                String name = ValueType.wireName(components[i]);
                positions.put(name, i);
                accessors.put(name, components[i].getAccessor());
            }
            Class<?>[] types =
                    Arrays.stream(components).map(RecordComponent::getType).toArray(Class<?>[]::new);
            try {
                return new Shape(type.getConstructor(types), positions, accessors);
            } catch (NoSuchMethodException hidden) {
                throw new IllegalArgumentException(type.getTypeName() + " needs a public constructor", hidden);
            }
        }
    };

    private Json() {}

    /** Rejects a type that this class cannot convert yet. */
    static void check(String where, ValueType type) {
        switch (type) {
            case ValueType.Struct struct ->
                struct.fields().forEach((name, field) -> check(where + "." + name, field));
            case ValueType.Scalar scalar -> {
                switch (scalar) {
                    case TEXT, INTEGER, BOOLEAN -> {}
                    case NUMBER, DECIMAL, TIMESTAMP ->
                        throw new UnsupportedOperationException(where + ": a worker does not support " + scalar + " yet");
                }
            }
        }
    }

    /** Reads one value. */
    static <T> T read(String text, Class<T> type) {
        return read(text, type, false);
    }

    /** Reads the arguments of a compute, an array with its one input. */
    static <T> T readArguments(String text, Class<T> type) {
        return read(text, type, true);
    }

    static String write(Object value, Class<?> type) {
        var out = new StringBuilder();
        write(out, value, type);
        return out.toString();
    }

    static String writeArguments(Object input, Class<?> type) {
        return "[" + write(input, type) + "]";
    }

    @SuppressWarnings("unchecked") // `value` returns an instance of the type, or the box of a primitive type.
    private static <T> T read(String text, Class<T> type, boolean arguments) {
        try (JsonParser in = FACTORY.createParser(text)) {
            in.nextToken();
            if (arguments) {
                expect(in, JsonToken.START_ARRAY, type);
                in.nextToken();
            }
            Object value = value(in, type);
            if (arguments) {
                in.nextToken();
                expect(in, JsonToken.END_ARRAY, type);
            }
            if (in.nextToken() != null) {
                throw mismatch(in, type);
            }
            return (T) value;
        } catch (IOException malformed) {
            throw new IllegalArgumentException("invalid JSON for " + type.getTypeName(), malformed);
        }
    }

    /** Reads the value at the current token, and leaves the parser at its last token. */
    private static Object value(JsonParser in, Class<?> type) throws IOException {
        return switch (ValueType.SCALARS.get(type)) {
            case null -> struct(in, type);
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
            case NUMBER, DECIMAL, TIMESTAMP -> throw new UnsupportedOperationException(type.getTypeName());
        };
    }

    private static Object struct(JsonParser in, Class<?> type) throws IOException {
        expect(in, JsonToken.START_OBJECT, type);
        Shape shape = SHAPES.get(type);
        var components = new Object[shape.positions().size()];
        Class<?>[] types = shape.constructor().getParameterTypes();
        while (in.nextToken() != JsonToken.END_OBJECT) {
            Integer position = shape.positions().get(in.currentName());
            in.nextToken();
            if (position == null) {
                // A row can have columns that the record leaves out.
                in.skipChildren();
            } else {
                components[position] = value(in, types[position]);
            }
        }
        for (var field : shape.positions().entrySet()) {
            if (components[field.getValue()] == null) {
                throw new IllegalArgumentException(type.getTypeName() + " needs the field " + field.getKey());
            }
        }
        try {
            return shape.constructor().newInstance(components);
        } catch (InvocationTargetException failed) {
            throw new IllegalArgumentException(type.getTypeName() + " rejects its fields", failed.getCause());
        } catch (ReflectiveOperationException inaccessible) {
            throw new IllegalStateException(inaccessible);
        }
    }

    private static void write(StringBuilder out, Object value, Class<?> type) {
        if (value == null) {
            throw new IllegalArgumentException("null is not a " + type.getTypeName());
        }
        switch (ValueType.SCALARS.get(type)) {
            case null -> {
                String separator = "{";
                for (var field : SHAPES.get(type).accessors().entrySet()) {
                    out.append(separator);
                    quote(out, field.getKey());
                    out.append(':');
                    write(out, get(value, field.getValue()), field.getValue().getReturnType());
                    separator = ",";
                }
                out.append(separator.equals("{") ? "{}" : "}");
            }
            case TEXT -> quote(out, (String) value);
            case INTEGER, BOOLEAN -> out.append(value);
            case NUMBER, DECIMAL, TIMESTAMP -> throw new UnsupportedOperationException(type.getTypeName());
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

    private static void expect(JsonParser in, JsonToken token, Class<?> type) throws IOException {
        if (in.currentToken() != token) {
            throw mismatch(in, type);
        }
    }

    /** Names the place and not the value, which can be private. */
    private static IllegalArgumentException mismatch(JsonParser in, Class<?> type) throws IOException {
        return new IllegalArgumentException(
                "expected " + type.getTypeName() + " and not " + in.currentToken() + " at " + in.getParsingContext().pathAsPointer());
    }
}
