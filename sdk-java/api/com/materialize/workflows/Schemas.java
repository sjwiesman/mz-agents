package com.materialize.workflows;

import mz_workflows_contracts.SchemaOuterClass;
import mz_workflows_contracts.SchemaOuterClass.Schema;
import mz_workflows_contracts.SchemaOuterClass.Type;

/** Describes types as the messages of schema.proto. The native core normalizes and checks them. */
final class Schemas {
    private Schemas() {}

    static Schema schema(ValueType type) {
        var definitions = new Definitions(ValueType.value(type));
        return schema(type(type, definitions), definitions);
    }

    /**
     * The arguments of a compute or observable are a tuple. An {@link Arguments} record has one element for
     * each component, in their order. Any other input is the only element.
     */
    static Schema arguments(ValueType input) {
        var definitions = new Definitions(input);
        var items = SchemaOuterClass.Tuple.newBuilder();
        if (input instanceof ValueType.Struct struct && struct.arguments() != null) {
            struct.arguments()
                    .forEach(name -> items.addItems(type(struct.fields().get(name), definitions)));
        } else {
            items.addItems(type(input, definitions));
        }
        return schema(Type.newBuilder().setTuple(items).build(), definitions);
    }

    /** One type on its own. A recursive type refers to the definitions that {@link #schema} has. */
    static Type type(ValueType type) {
        return type(ValueType.value(type), new Definitions(type));
    }

    private static Schema schema(Type root, Definitions definitions) {
        var out = Schema.newBuilder().setRoot(root);
        definitions.types().forEach((name, type) -> out.addDefinitions(
                SchemaOuterClass.Definition.newBuilder().setName(name).setType(body(type, definitions))));
        return out.build();
    }

    private static Type type(ValueType type, Definitions definitions) {
        String name = definitions.name(type);
        return name == null ? body(type, definitions) : Type.newBuilder().setRef(name).build();
    }

    private static Type body(ValueType type, Definitions definitions) {
        var out = Type.newBuilder();
        switch (type) {
            case ValueType.Scalar scalar -> {
                switch (scalar) {
                    case TEXT -> out.setText(SchemaOuterClass.Text.getDefaultInstance());
                    case INTEGER -> out.setInteger(SchemaOuterClass.Integer.getDefaultInstance());
                    case NUMBER -> out.setScalar(Type.Scalar.NUMBER);
                    case BOOLEAN -> out.setScalar(Type.Scalar.BOOLEAN);
                    case DECIMAL -> out.setScalar(Type.Scalar.DECIMAL);
                    case TIMESTAMP -> out.setScalar(Type.Scalar.TIMESTAMP);
                    case JSON -> out.setScalar(Type.Scalar.JSON);
                    case NULL -> out.setScalar(Type.Scalar.NULL);
                }
            }
            case ValueType.Whole whole -> {
                var integer = out.getIntegerBuilder();
                if (whole.min() != Long.MIN_VALUE) {
                    integer.setMinimum(whole.min());
                }
                if (whole.max() != Long.MAX_VALUE) {
                    integer.setMaximum(whole.max());
                }
            }
            case ValueType.Text(var size) -> {
                var text = out.getTextBuilder().setMinLength(size.min());
                if (size.hasMax()) {
                    text.setMaxLength(size.max());
                }
            }
            case ValueType.Literal literal -> out.getLiteralBuilder().addAllValues(literal.values());
            case ValueType.ListOf(var item, var size) -> {
                var list = out.getListBuilder().setItem(type(item, definitions)).setMinLength(size.min());
                if (size.hasMax()) {
                    list.setMaxLength(size.max());
                }
            }
            case ValueType.TupleOf(var items) -> {
                var tuple = out.getTupleBuilder();
                items.forEach(item -> tuple.addItems(type(item, definitions)));
            }
            case ValueType.MapOf(var key, var value, var size) -> {
                var map = out.getMapBuilder()
                        .setKey(type(key, definitions))
                        .setValue(type(value, definitions))
                        .setMinLength(size.min());
                if (size.hasMax()) {
                    map.setMaxLength(size.max());
                }
            }
            case ValueType.Struct struct -> {
                var fields = out.getRecordBuilder();
                struct.fields().forEach((name, field) -> fields.addFields(
                        SchemaOuterClass.Field.newBuilder().setName(name).setType(type(field, definitions))));
            }
            case ValueType.Union union -> {
                var options = out.getUnionBuilder();
                union.options().forEach(option -> options.addOptions(type(option, definitions)));
            }
            case ValueType.Ref ref -> throw new AssertionError(ref);
        }
        return out.build();
    }
}
