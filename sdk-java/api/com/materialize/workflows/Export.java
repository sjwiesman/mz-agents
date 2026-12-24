package com.materialize.workflows;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Writes declarations as ProtoJSON, with the field names of application.proto. */
final class Export {
    private static final int CONTRACT_VERSION = 1;

    private Export() {}

    static String application(ApplicationDefinition app) {
        var out = new StringBuilder();
        write(out, object(
                "version", CONTRACT_VERSION,
                "build", app.buildId(),
                "views", app.views().stream().map(Export::view).toList(),
                "functions", app.functions().stream().map(Export::function).toList(),
                "actions", app.actions().stream().map(Export::action).toList(),
                "pools", app.pools().stream().map(Export::pool).toList()));
        return out.toString();
    }

    private static Map<String, Object> view(View<?> view) {
        return object("name", view.name(), "key_column", view.keyColumn(), "row", schema(view.type()));
    }

    private static Map<String, Object> function(Definition definition) {
        return switch (definition) {
            case Compute<?, ?> compute -> {
                // The arguments are a tuple, so a compute with one input has one element.
                var args = object("root", object("tuple", object("items", List.of(type(compute.inputType())))));
                yield function(
                        compute.name(), "compute", object("args", args), compute.outputType(), compute.grants());
            }
            case Workflow<?, ?> workflow -> {
                var over = object("over", workflow.over().name());
                yield function(workflow.name(), "workflow", over, workflow.outputType(), workflow.grants());
            }
            case View<?> _, Pool _, Action<?, ?> _ -> throw new AssertionError(definition);
        };
    }

    private static Map<String, Object> function(
            String name, String kind, Object details, ValueType result, Grants grants) {
        return object(
                "name", name,
                kind, details,
                "result", schema(result),
                "views", names(grants.views()),
                "calls", names(grants.computes()),
                "commit", names(grants.actions()));
    }

    private static Map<String, Object> action(Action<?, ?> action) {
        var provider = object("receipt", schema(action.receiptType()), "timeout_ms", action.timeoutMillis());
        if (action.lookupMillis() > 0) {
            provider.put("lookup_ms", action.lookupMillis());
        }
        if (!action.pools().isEmpty()) {
            // Zero keeps room for a waiting request at once. An absent field would never keep it.
            provider.put("rules", object("reserve_after_ms", 0));
        }
        return object(
                "name", action.name(),
                "target", schema(action.targetType()),
                "identity", object("fields", action.key().fields()),
                "provider", provider);
    }

    private static Map<String, Object> pool(Pool pool) {
        return object("name", pool.name(), "fixed", pool.limit());
    }

    private static List<String> names(List<? extends Definition> definitions) {
        return definitions.stream().map(Definition::name).toList();
    }

    private static Map<String, Object> schema(ValueType type) {
        return object("root", type(type));
    }

    private static Map<String, Object> type(ValueType type) {
        return switch (type) {
            case ValueType.Scalar scalar -> switch (scalar) {
                case TEXT -> object("text", object());
                case INTEGER -> object("integer", object());
                case NUMBER, BOOLEAN, DECIMAL, TIMESTAMP -> object("scalar", scalar.name());
            };
            case ValueType.Struct struct -> {
                var fields = struct.fields().entrySet().stream()
                        .map(field -> object("name", field.getKey(), "type", type(field.getValue())))
                        .toList();
                yield object("record", object("fields", fields));
            }
        };
    }

    /** Pairs of a name and a value, in this order. */
    private static Map<String, Object> object(Object... pairs) {
        var found = new LinkedHashMap<String, Object>();
        for (int i = 0; i < pairs.length; i += 2) {
            found.put((String) pairs[i], pairs[i + 1]);
        }
        return found;
    }

    private static void write(StringBuilder out, Object value) {
        switch (value) {
            case Map<?, ?> map -> {
                out.append('{');
                String separator = "";
                for (var entry : map.entrySet()) {
                    out.append(separator);
                    write(out, entry.getKey());
                    out.append(':');
                    write(out, entry.getValue());
                    separator = ",";
                }
                out.append('}');
            }
            case List<?> list -> {
                out.append('[');
                String separator = "";
                for (Object item : list) {
                    out.append(separator);
                    write(out, item);
                    separator = ",";
                }
                out.append(']');
            }
            case String text -> quote(out, text);
            default -> out.append(value);
        }
    }

    private static void quote(StringBuilder out, String text) {
        out.append('"');
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '"' || c == '\\') {
                out.append('\\').append(c);
            } else if (c < ' ') {
                out.append(String.format("\\u%04x", (int) c));
            } else {
                out.append(c);
            }
        }
        out.append('"');
    }
}
