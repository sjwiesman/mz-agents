package com.materialize.workflows;

import java.lang.reflect.AnnotatedArrayType;
import java.lang.reflect.AnnotatedParameterizedType;
import java.lang.reflect.AnnotatedType;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.RecordComponent;
import java.lang.reflect.Type;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * The JSON Schema of what a model writes, and the defaults of what it leaves out.
 *
 * <p>The schema has the form that pydantic gives the same type, because hosts of one application have to
 * agree on it. Records and enums are definitions. Fields keep the order of the components in
 * {@code required}, and constants keep theirs. There are two variants:
 *
 * <ul>
 *   <li>With {@link Title} on the root, the one of {@code mz_workflows}.
 *   <li>Without it, the one of {@code mz_sdk_python}: records and fields have no derived titles, every record
 *       rejects other fields, and {@code required} is sorted and always present.
 * </ul>
 *
 * <p>The {@link ValueType} has already checked the types, so this only follows them. It reads the Java types
 * again because the portable ones have no names, annotations or order.
 */
final class ModelSchema {
    private static final String DEFINITIONS = "#/$defs/";
    private static final String NULL = "{\"type\":\"null\"}";

    /**
     * A record component. The description, title and default are null if there is none. The extra keywords
     * are those of {@link SchemaJson}.
     */
    private record Field(
            String where,
            String name,
            Type type,
            AnnotatedType annotated,
            String description,
            String title,
            String fallback,
            Map<String, String> extra) {}

    /** The components in their own order. */
    private static final ClassValue<List<Field>> FIELDS = new ClassValue<>() {
        @Override
        protected List<Field> computeValue(Class<?> type) {
            return Arrays.stream(type.getRecordComponents())
                    .map(component -> field(type, component))
                    .toList();
        }
    };

    private final boolean titled;
    private final Map<Class<?>, String> names;
    private final SortedMap<String, SortedMap<String, String>> definitions = new TreeMap<>(Checks.CODE_POINTS);
    private final Map<String, Integer> references = new HashMap<>();

    /** The types with a definition, which can still be incomplete. */
    private final Set<Class<?>> defined = new LinkedHashSet<>();

    /** The inline records and sealed interfaces that are being written. */
    private final Set<Class<?>> open = new HashSet<>();

    private ModelSchema(boolean titled, Map<Class<?>, String> names) {
        this.titled = titled;
        this.names = names;
    }

    /**
     * The schema of tool arguments. The root is always an object that rejects other fields, and it has no
     * title because the tool has a name.
     *
     * @throws IllegalArgumentException if a default does not have the type of its component
     */
    static String parameters(Class<?> type, ValueType.Struct portable) {
        return write(type, portable, true);
    }

    /**
     * The schema of an answer.
     *
     * @throws IllegalArgumentException if a default does not have the type of its component
     */
    static String output(Class<?> type, ValueType portable) {
        return write(type, portable, false);
    }

    /**
     * Adds the defaults of missing fields to canonical text that a model wrote, at every level. A decimal that
     * is a number becomes text, because the schema allows both. Whatever does not fit the type stays as it is,
     * so that {@link Json#problems} can report it.
     */
    static String arguments(Class<?> type, String json) {
        return complete(type, json, Set.of());
    }

    private static String write(Class<?> type, ValueType portable, boolean isParameters) {
        ValueType.value(portable);
        boolean titled = type.isAnnotationPresent(Title.class);
        // Whether two types share a simple name is only known at the end, so the first pass finds the types.
        var found = new ModelSchema(titled, Map.of());
        found.schema(type, null);
        return new ModelSchema(titled, names(found.defined)).root(type, isParameters);
    }

    private static Map<Class<?>, String> names(Collection<Class<?>> types) {
        var names = new HashMap<Class<?>, String>();
        for (Class<?> type : types) {
            boolean shared = types.stream()
                    .anyMatch(other -> other != type && other.getSimpleName().equals(type.getSimpleName()));
            String name = shared ? type.getName().replace("$", "__").replace(".", "__") : type.getSimpleName();
            names.put(type, name.replaceAll("[^a-zA-Z0-9_-]", "_"));
        }
        return names;
    }

    private String root(Class<?> type, boolean isParameters) {
        var root = schema(type, null);
        if (root.containsKey("$ref")) {
            String name = target(root);
            boolean isRecursive = references.get(name) > 1;
            if (isParameters || !isRecursive) {
                var body = new TreeMap<>(definitions.get(name));
                root.remove("$ref");
                body.putAll(root);
                root = body;
            }
            if (!isRecursive) {
                definitions.remove(name);
            }
        }
        if (isParameters) {
            root.remove("title");
            root.put("additionalProperties", "false");
        }
        if (!definitions.isEmpty()) {
            var bodies = keywords();
            definitions.forEach((name, body) -> bodies.put(name, text(body)));
            root.put("$defs", text(bodies));
        }
        return text(root);
    }

    /** The keywords of a type with their values. The caller can change the map. */
    private SortedMap<String, String> schema(Type type, AnnotatedType annotated) {
        var out = keywords();
        switch (type) {
            case ParameterizedType generic when generic.getRawType() == Optional.class -> {
                var empty = keywords();
                empty.put("type", "\"null\"");
                return anyOf(List.of(argument(generic, annotated, 0), empty));
            }
            case ParameterizedType generic when generic.getRawType() == Map.class -> {
                var values = argument(generic, annotated, 1);
                out.put("additionalProperties", values.isEmpty() ? "true" : text(values));
                var keys = argument(generic, annotated, 0);
                keys.remove("type");
                if (!keys.isEmpty()) {
                    out.put("propertyNames", text(keys));
                }
                sizes(out, "Properties", size(annotated));
                out.put("type", "\"object\"");
            }
            case ParameterizedType list -> list(out, argument(list, annotated, 0), annotated);
            case Class<?> array when array.isArray() -> {
                AnnotatedType item =
                        annotated instanceof AnnotatedArrayType of ? of.getAnnotatedGenericComponentType() : null;
                list(out, schema(array.getComponentType(), item), annotated);
            }
            case Class<?> plain when isAlias(plain) -> {
                return alias(plain);
            }
            case Class<?> plain when plain.isRecord() || plain.isEnum() -> {
                return definition(plain);
            }
            default -> {
                OneOf oneOf = annotated == null ? null : annotated.getAnnotation(OneOf.class);
                if (oneOf != null) {
                    literal(out, oneOf);
                } else {
                    String name = type.getTypeName();
                    scalar(
                            out,
                            annotated == null
                                    ? ValueType.of(name, (Class<?>) type)
                                    : ValueType.of(name, annotated));
                }
            }
        }
        return out;
    }

    private SortedMap<String, String> argument(ParameterizedType type, AnnotatedType annotated, int index) {
        return schema(
                type.getActualTypeArguments()[index],
                ((AnnotatedParameterizedType) annotated).getAnnotatedActualTypeArguments()[index]);
    }

    private static void list(SortedMap<String, String> out, SortedMap<String, String> item, AnnotatedType annotated) {
        out.put("items", text(item));
        sizes(out, "Items", size(annotated));
        out.put("type", "\"array\"");
    }

    private static ValueType.Size size(AnnotatedType annotated) {
        Length length = annotated == null ? null : annotated.getAnnotation(Length.class);
        return length == null ? ValueType.Size.ANY : new ValueType.Size(length.min(), length.max());
    }

    private static void sizes(SortedMap<String, String> out, String what, ValueType.Size size) {
        if (size.min() > 0) {
            out.put("min" + what, Integer.toString(size.min()));
        }
        if (size.hasMax()) {
            out.put("max" + what, Integer.toString(size.max()));
        }
    }

    /** A type without parts. The others need their Java type, so {@link #schema} writes them. */
    private static void scalar(SortedMap<String, String> out, ValueType type) {
        switch (type) {
            case ValueType.Whole whole -> {
                if (whole.min() != Long.MIN_VALUE) {
                    out.put("minimum", Long.toString(whole.min()));
                }
                if (whole.max() != Long.MAX_VALUE) {
                    out.put("maximum", Long.toString(whole.max()));
                }
                out.put("type", "\"integer\"");
            }
            case ValueType.Text text -> {
                sizes(out, "Length", text.size());
                out.put("type", "\"string\"");
            }
            case ValueType.Scalar scalar -> {
                switch (scalar) {
                    case TEXT -> out.put("type", "\"string\"");
                    case INTEGER -> out.put("type", "\"integer\"");
                    case NUMBER -> out.put("type", "\"number\"");
                    case BOOLEAN -> out.put("type", "\"boolean\"");
                    case DECIMAL -> out.put("anyOf", "[{\"type\":\"number\"},{\"type\":\"string\"}]");
                    case TIMESTAMP -> {
                        out.put("format", "\"date-time\"");
                        out.put("type", "\"string\"");
                    }
                    case NULL -> out.put("type", "\"null\"");
                    case JSON -> {} // An empty schema accepts everything.
                }
            }
            default -> throw new AssertionError(type);
        }
    }

    /** Only the values of one type are present, which the {@link TypeReader} has checked. */
    private static void literal(SortedMap<String, String> out, OneOf oneOf) {
        var values = new ArrayList<String>();
        Arrays.stream(oneOf.value()).map(Json::quote).forEach(values::add);
        Arrays.stream(oneOf.integers()).mapToObj(Long::toString).forEach(values::add);
        Arrays.stream(oneOf.numbers()).mapToObj(ValueCodec::writeNumber).forEach(values::add);
        for (boolean value : oneOf.booleans()) {
            values.add(Boolean.toString(value));
        }
        if (values.size() == 1) {
            out.put("const", values.getFirst());
        } else {
            out.put("enum", array(values));
        }
        scalar(out, new ValueType.Literal(values).scalar());
    }

    /** One of several schemas, without unions inside the union. */
    private static SortedMap<String, String> anyOf(List<SortedMap<String, String>> schemas) {
        List<String> options = schemas.stream()
                .flatMap(schema -> schema.size() == 1 && schema.containsKey("anyOf")
                        ? Json.items(schema.get("anyOf")).stream()
                        : Stream.of(text(schema)))
                .distinct()
                .toList();
        var out = keywords();
        if (options.size() == 1) {
            out.putAll(Json.members(options.getFirst()));
        } else {
            out.put("anyOf", array(options));
        }
        return out;
    }

    /** Whether a type only stands for others. It then has a definition only if it is recursive. */
    private static boolean isAlias(Class<?> type) {
        return RecordForms.isInline(type) || isTuple(type) || type.isInterface() && type.isSealed();
    }

    private static boolean isTuple(Class<?> type) {
        return type.isAnnotationPresent(Tuple.class);
    }

    private SortedMap<String, String> alias(Class<?> type) {
        if (!open.add(type)) {
            defined.add(type);
            return reference(type);
        }
        SortedMap<String, String> body;
        if (isTuple(type)) {
            List<String> items =
                    FIELDS.get(type).stream().map(field -> text(element(field))).toList();
            String size = Integer.toString(items.size());
            body = keywords();
            body.put("maxItems", size);
            body.put("minItems", size);
            // JSON Schema does not allow an empty list of elements.
            if (!items.isEmpty()) {
                body.put("prefixItems", array(items));
            }
            body.put("type", "\"array\"");
        } else if (type.isRecord()) {
            body = element(FIELDS.get(type).getFirst());
        } else {
            body = anyOf(TypeReader.records(type).stream()
                    .map(option -> schema(option, null))
                    .toList());
        }
        describe(body, type);
        open.remove(type);
        if (!defined.contains(type)) {
            return body;
        }
        definitions.put(name(type), body);
        return reference(type);
    }

    private SortedMap<String, String> definition(Class<?> type) {
        if (defined.add(type)) {
            var body = type.isEnum() ? enumeration(type) : record(type);
            describe(body, type);
            definitions.put(name(type), body);
        }
        return reference(type);
    }

    private SortedMap<String, String> enumeration(Class<?> type) {
        var body = keywords();
        body.put("enum", array(TypeReader.constants(type).entrySet().stream()
                .sorted(Comparator.comparingInt(constant -> ((Enum<?>) constant.getValue()).ordinal()))
                .map(constant -> Json.quote(constant.getKey()))
                .toList()));
        body.put("title", title(type));
        body.put("type", "\"string\"");
        return body;
    }

    private SortedMap<String, String> record(Class<?> type) {
        var properties = keywords();
        var required = new ArrayList<String>();
        for (Field field : FIELDS.get(type)) {
            properties.put(field.name(), text(property(field)));
            if (field.fallback() == null) {
                required.add(field.name());
            }
        }
        var body = keywords();
        if (titled) {
            body.put("title", title(type));
        } else {
            body.put("additionalProperties", "false");
            required.sort(Checks.CODE_POINTS);
        }
        body.put("properties", text(properties));
        if (!titled || !required.isEmpty()) {
            body.put("required", array(required.stream().map(Json::quote).toList()));
        }
        body.put("type", "\"object\"");
        return body;
    }

    /** The component of an inline record or a tuple, which is never missing. */
    private SortedMap<String, String> element(Field field) {
        if (field.fallback() != null) {
            throw new IllegalArgumentException(
                    field.where() + ": @DefaultJson is for a field, and an @Inline or @Tuple record has none");
        }
        return annotated(field);
    }

    /** The type of a component with its own title, description and extra keywords, which come last. */
    private SortedMap<String, String> annotated(Field field) {
        var out = schema(field.type(), field.annotated());
        if (field.title() != null) {
            out.put("title", Json.quote(field.title()));
        }
        if (field.description() != null) {
            out.put("description", Json.quote(field.description()));
        }
        out.putAll(field.extra());
        return out;
    }

    private SortedMap<String, String> property(Field field) {
        var out = annotated(field);
        if (titled && !out.containsKey("title") && !hasOwnTitle(out)) {
            out.put("title", Json.quote(title(field.name())));
        }
        if (field.fallback() != null) {
            out.put("default", checkedDefault(field));
        }
        if (out.containsKey("$ref")) {
            // Pydantic leaves out what the definition already says.
            var target = definitions.get(target(out));
            if (target != null) {
                out.entrySet().removeIf(entry -> entry.getValue().equals(target.get(entry.getKey())));
            }
        }
        return out;
    }

    /** Whether a definition describes the value, or the value of an Optional. */
    private static boolean hasOwnTitle(SortedMap<String, String> schema) {
        if (!schema.containsKey("anyOf")) {
            return schema.containsKey("$ref");
        }
        List<String> options = Json.items(schema.get("anyOf"));
        return options.size() == 2
                && options.getLast().equals(NULL)
                && Json.members(options.getFirst()).containsKey("$ref");
    }

    private SortedMap<String, String> reference(Class<?> type) {
        String name = name(type);
        references.merge(name, 1, Integer::sum);
        var out = keywords();
        out.put("$ref", Json.quote(DEFINITIONS + name));
        return out;
    }

    private String name(Class<?> type) {
        return names.getOrDefault(type, type.getName());
    }

    private static String target(SortedMap<String, String> reference) {
        return Json.text(reference.get("$ref")).substring(DEFINITIONS.length());
    }

    private static void describe(SortedMap<String, String> out, Class<?> type) {
        Description description = type.getAnnotation(Description.class);
        if (description != null) {
            out.put("description", Json.quote(Checks.text(type.getTypeName(), "a description", description.value())));
        }
    }

    private static String title(Class<?> type) {
        Title title = type.getAnnotation(Title.class);
        return Json.quote(title == null || title.value().isEmpty() ? type.getSimpleName() : title.value());
    }

    /** Capitalizes a name like {@code str.title()} in Python, where a digit or underscore also ends a word. */
    private static String title(String name) {
        var out = new StringBuilder();
        boolean inWord = false;
        for (int c : name.codePoints().toArray()) {
            out.appendCodePoint(inWord ? Character.toLowerCase(c) : Character.toTitleCase(c));
            inWord = Character.isLowerCase(c) || Character.isUpperCase(c) || Character.isTitleCase(c);
        }
        return out.toString().replace('_', ' ').strip();
    }

    private static Field field(Class<?> type, RecordComponent component) {
        String where = type.getTypeName() + "." + component.getName();
        Description description = component.getAnnotation(Description.class);
        Title title = component.getAnnotation(Title.class);
        DefaultJson fallback = component.getAnnotation(DefaultJson.class);
        SchemaJson extra = component.getAnnotation(SchemaJson.class);
        return new Field(
                where,
                ValueType.wireName(component),
                component.getGenericType(),
                component.getAnnotatedType(),
                description == null ? null : Checks.text(where, "a description", description.value()),
                title == null ? null : Checks.text(where, "a title", title.value()),
                fallback == null ? null : canonical(where + ": @DefaultJson", fallback.value()),
                extra == null ? Map.of() : extra(where + ": @SchemaJson", extra.value()));
    }

    private static String canonical(String where, String json) {
        try {
            return Json.write(Json.read(json, Object.class), Object.class);
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException(where + " is not a JSON value", invalid);
        }
    }

    /** The extra keywords by name. This checks only what the rest of this class relies on. */
    private static Map<String, String> extra(String where, String json) {
        String object = canonical(where, json);
        if (!object.startsWith("{")) {
            throw new IllegalArgumentException(where + " is not a JSON object");
        }
        var extra = Json.members(object);
        for (String reserved : List.of("$defs", "$ref", "default")) {
            if (extra.containsKey(reserved)) {
                throw new IllegalArgumentException(where + " cannot set " + reserved);
            }
        }
        // An Optional or a sealed interface takes the options apart.
        String anyOf = extra.get("anyOf");
        if (anyOf != null
                && !(anyOf.startsWith("[{")
                        && Json.items(anyOf).stream().allMatch(option -> option.startsWith("{")))) {
            throw new IllegalArgumentException(where + ": anyOf is not a list of objects");
        }
        return extra;
    }

    /** The complete default, once its type and the constructor of its record accept it. */
    private static String checkedDefault(Field field) {
        String json = completeDefault(field, Set.of());
        var problems = Json.problems(json, ValueType.of(field.where(), field.annotated()));
        if (!problems.isEmpty()) {
            throw new IllegalArgumentException(field.where() + ": @DefaultJson: " + String.join("; ", problems));
        }
        if (field.type() instanceof Class<?> type) {
            try {
                Json.read(json, type);
            } catch (IllegalArgumentException rejected) {
                throw new IllegalArgumentException(
                        field.where() + ": @DefaultJson: " + rejected.getMessage(), rejected);
            }
        }
        return json;
    }

    /** A default can leave out fields that have defaults too. The path has the ones around this one. */
    private static String completeDefault(Field field, Set<Field> path) {
        if (path.contains(field)) {
            throw new IllegalArgumentException(field.where() + ": @DefaultJson contains itself");
        }
        var inner = new HashSet<>(path);
        inner.add(field);
        return complete(field.type(), field.fallback(), inner);
    }

    private static String complete(Type type, String json, Set<Field> path) {
        return switch (type) {
            case ParameterizedType generic when generic.getRawType() == Optional.class ->
                json.equals("null") ? json : complete(generic.getActualTypeArguments()[0], json, path);
            case ParameterizedType generic when generic.getRawType() == Map.class -> {
                if (!json.startsWith("{")) {
                    yield json;
                }
                var members = keywords();
                Json.members(json).forEach((key, value) ->
                        members.put(key, complete(generic.getActualTypeArguments()[1], value, path)));
                yield text(members);
            }
            case ParameterizedType list -> completeItems(list.getActualTypeArguments()[0], json, path);
            case Class<?> array when array.isArray() -> completeItems(array.getComponentType(), json, path);
            case Class<?> inline when RecordForms.isInline(inline) ->
                complete(FIELDS.get(inline).getFirst().type(), json, path);
            case Class<?> tuple when isTuple(tuple) -> completeTuple(FIELDS.get(tuple), json, path);
            case Class<?> record when record.isRecord() -> completeRecord(record, json, path);
            case Class<?> union when isAlias(union) -> completeUnion(TypeReader.records(union), json, path);
            case Class<?> scalar when scalar == BigDecimal.class || scalar == Instant.class -> respell(json, scalar);
            case Class<?> scalar when scalar == double.class || scalar == Double.class -> respell(json, Double.class);
            default -> json;
        };
    }

    private static String completeItems(Type item, String json, Set<Field> path) {
        return json.startsWith("[")
                ? array(Json.items(json).stream().map(value -> complete(item, value, path)).toList())
                : json;
    }

    private static String completeTuple(List<Field> fields, String json, Set<Field> path) {
        if (!json.startsWith("[")) {
            return json;
        }
        var items = new ArrayList<>(Json.items(json));
        for (int i = 0; i < Math.min(items.size(), fields.size()); i++) {
            items.set(i, complete(fields.get(i).type(), items.get(i), path));
        }
        return array(items);
    }

    private static String completeRecord(Class<?> type, String json, Set<Field> path) {
        if (!json.startsWith("{")) {
            return json;
        }
        var members = keywords();
        members.putAll(Json.members(json));
        for (Field field : FIELDS.get(type)) {
            String value = members.get(field.name());
            if (value != null) {
                members.put(field.name(), complete(field.type(), value, path));
            } else if (field.fallback() != null) {
                members.put(field.name(), completeDefault(field, path));
            }
        }
        return text(members);
    }

    /**
     * Completes the option that explains most of the written fields. Of several, the one with the fewest fields
     * needs the fewest defaults.
     */
    private static String completeUnion(List<Class<?>> options, String json, Set<Field> path) {
        if (options.size() == 1) {
            return complete(options.getFirst(), json, path);
        }
        Set<String> written = json.startsWith("{") ? Json.members(json).keySet() : Set.of();
        String best = json;
        long most = -1;
        int fewest = 0;
        for (Class<?> option : options) {
            List<Field> fields = option.isRecord() && !isAlias(option) ? FIELDS.get(option) : List.of();
            long known = fields.stream().filter(field -> written.contains(field.name())).count();
            if (known < most || known == most && fields.size() >= fewest) {
                continue;
            }
            String completed = complete(option, json, path);
            if (Unions.pick(List.of(ValueType.of(option.getTypeName(), option)), completed) == 0) {
                best = completed;
                most = known;
                fewest = fields.size();
            }
        }
        return best;
    }

    private static String respell(String json, Class<?> type) {
        try {
            return Json.write(Json.read(json, type), type);
        } catch (IllegalArgumentException invalid) {
            return json;
        }
    }

    private static SortedMap<String, String> keywords() {
        return new TreeMap<>(Checks.CODE_POINTS);
    }

    private static String text(SortedMap<String, String> members) {
        return Json.object(members.entrySet().stream()
                .flatMap(member -> List.of(member.getKey(), member.getValue()).stream())
                .toArray(String[]::new));
    }

    private static String array(List<String> items) {
        return Json.array(items.toArray(String[]::new));
    }
}
