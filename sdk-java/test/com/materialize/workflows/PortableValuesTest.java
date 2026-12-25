package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import java.util.List;
import mz_workflows_contracts.SchemaOuterClass;
import mz_workflows_contracts.SchemaOuterClass.Field;
import mz_workflows_contracts.SchemaOuterClass.Identity;
import mz_workflows_contracts.SchemaOuterClass.Schema;
import mz_workflows_contracts.SchemaOuterClass.Type;

/** Canonical text and keys from the native core. This needs the shared library. */
public final class PortableValuesTest {
    private static final Type TEXT = Type.newBuilder()
            .setText(SchemaOuterClass.Text.getDefaultInstance())
            .build();

    private PortableValuesTest() {}

    static void run() {
        canonical();
        keys();
        mismatches();
    }

    private static void canonical() {
        equal("{\"a\":[0,-0.0],\"b\":1.0}", PortableValues.canonical(" { \"b\" : 1e0, \"a\" : [ -0, -0.0 ] } "));
        equal("\"\u00e9\ud83d\ude9a\"", PortableValues.canonical("\"\\u00e9\ud83d\ude9a\""));

        var type = IllegalArgumentException.class;
        for (String bad : new String[] {"", "01", "{\"a\":1,\"a\":1}", "9223372036854775808", "\"\\ud800\""}) {
            fails(type, "", () -> PortableValues.canonical(bad));
        }
        fails(type, "valid Unicode", () -> PortableValues.canonical("\"\ud800\""));
    }

    private static void keys() {
        equal("a/b", PortableValues.identify("\"a/b\"", schema(TEXT), identity()));
        // Only a key with several parts escapes them.
        String target = "{\"case\":\"a/b~c\",\"units\":7}";
        equal("a/b~c", PortableValues.identify(target, purchase(), identity("case")));
        equal("7/a~1b~0c", PortableValues.identify(target, purchase(), identity("units", "case")));
    }

    private static void mismatches() {
        var type = IllegalArgumentException.class;
        var text = schema(TEXT);
        fails(type, "a key cannot be empty", () -> PortableValues.identify("\"\"", text, identity()));
        fails(type, "canonical", () -> PortableValues.identify(" \"a\"", text, identity()));
        fails(type, "not a valid text", () -> PortableValues.identify("1", text, identity()));
        fails(type, "missing", () -> PortableValues.identify("{}", purchase(), identity("missing")));
        fails(type, "needs a kind", () -> PortableValues.identify("1", Schema.getDefaultInstance(), identity()));
    }

    private static Schema purchase() {
        var units = Type.newBuilder().setInteger(SchemaOuterClass.Integer.getDefaultInstance());
        var fields = SchemaOuterClass.Record.newBuilder()
                .addFields(Field.newBuilder().setName("case").setType(TEXT))
                .addFields(Field.newBuilder().setName("units").setType(units));
        return schema(Type.newBuilder().setRecord(fields).build());
    }

    private static Schema schema(Type root) {
        return Schema.newBuilder().setRoot(root).build();
    }

    private static Identity identity(String... fields) {
        return Identity.newBuilder().addAllFields(List.of(fields)).build();
    }
}
