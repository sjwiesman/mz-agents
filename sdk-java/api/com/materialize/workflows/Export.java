package com.materialize.workflows;

import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Message;
import java.util.List;
import mz_workflows_contracts.ApplicationOuterClass;
import mz_workflows_contracts.RulesOuterClass;
import mz_workflows_contracts.SchemaOuterClass;
import mz_workflows_contracts.SchemaOuterClass.Schema;
import mz_workflows_contracts.SchemaOuterClass.Type;

/**
 * Describes declarations as the messages of application.proto, and what a policy returns as those of
 * rules.proto. The native core checks both and decides the bytes of the artifact.
 */
final class Export {
    private static final int CONTRACT_VERSION = 1;

    private Export() {}

    static ApplicationOuterClass.Application application(ApplicationDefinition app) {
        var out = ApplicationOuterClass.Application.newBuilder()
                .setVersion(CONTRACT_VERSION)
                .setBuild(app.buildId());
        app.views().forEach(view -> out.addViews(view(view)));
        app.functions().forEach(function -> out.addFunctions(function(function)));
        app.actions().forEach(action -> out.addActions(action(action)));
        app.pools().forEach(pool -> out.addPools(pool(pool)));
        return out.build();
    }

    static RulesOuterClass.Rules rules(List<Rule> rules) {
        var out = RulesOuterClass.Rules.newBuilder();
        for (Rule rule : rules) {
            switch (rule) {
                case Rule.Take take -> out.addRulesBuilder()
                        .getTakeBuilder()
                        .setPool(take.pool().name())
                        .setKey(take.key())
                        .setUnits(RulesOuterClass.Amount.newBuilder().setConstant(take.units()));
            }
        }
        return out.build();
    }

    /**
     * Writes a message as ProtoJSON on one line, with the field names of the schema. Like every ProtoJSON
     * writer it leaves out defaults without presence. It covers the kinds of field in application.proto.
     */
    static String json(Message message) {
        var out = new StringBuilder();
        write(out, message);
        return out.toString();
    }

    private static ApplicationOuterClass.View view(View<?> view) {
        return ApplicationOuterClass.View.newBuilder()
                .setName(view.name())
                .setKeyColumn(view.keyColumn())
                .setRow(schema(view.type()))
                .build();
    }

    private static ApplicationOuterClass.Function function(Definition definition) {
        return switch (definition) {
            case Compute<?, ?> compute -> {
                // The arguments are a tuple, so a compute with one input has one element.
                var args = SchemaOuterClass.Tuple.newBuilder().addItems(type(compute.inputType()));
                yield function(compute.name(), compute.outputType(), compute.grants())
                        .setCompute(ApplicationOuterClass.Compute.newBuilder()
                                .setArgs(Schema.newBuilder().setRoot(Type.newBuilder().setTuple(args))))
                        .build();
            }
            case Workflow<?, ?> workflow -> function(workflow.name(), workflow.outputType(), workflow.grants())
                    .setWorkflow(ApplicationOuterClass.Workflow.newBuilder().setOver(workflow.over().name()))
                    .build();
            case Decision<?, ?> decision -> {
                var kind = ApplicationOuterClass.Decision.newBuilder().setOver(decision.over().name());
                if (!decision.pools().isEmpty()) {
                    // As for an action, zero keeps room for a waiting decision at once.
                    kind.setRules(ApplicationOuterClass.RuleSettings.newBuilder()
                            .setWait(decision.waits())
                            .setReserveAfterMs(0));
                }
                yield function(decision.name(), decision.outputType(), decision.grants())
                        .setDecision(kind)
                        .build();
            }
            case View<?> _, Pool _, Action<?, ?> _ -> throw new AssertionError(definition);
        };
    }

    private static ApplicationOuterClass.Function.Builder function(String name, ValueType result, Grants grants) {
        return ApplicationOuterClass.Function.newBuilder()
                .setName(name)
                .setResult(schema(result))
                .addAllViews(names(grants.views()))
                .addAllCalls(names(grants.computes()))
                .addAllCommit(names(grants.actions()));
    }

    private static ApplicationOuterClass.Action action(Action<?, ?> action) {
        var provider = ApplicationOuterClass.Provider.newBuilder()
                .setReceipt(schema(action.receiptType()))
                .setTimeoutMs(action.timeoutMillis())
                .setLookupMs(action.lookupMillis());
        if (!action.pools().isEmpty()) {
            // Zero keeps room for a waiting request at once. An absent field would never keep it.
            provider.setRules(ApplicationOuterClass.RuleSettings.newBuilder().setReserveAfterMs(0));
        }
        return ApplicationOuterClass.Action.newBuilder()
                .setName(action.name())
                .setTarget(schema(action.targetType()))
                .setIdentity(SchemaOuterClass.Identity.newBuilder().addAllFields(action.key().fields()))
                .setProvider(provider)
                .build();
    }

    private static ApplicationOuterClass.Pool pool(Pool pool) {
        return ApplicationOuterClass.Pool.newBuilder()
                .setName(pool.name())
                .setFixed(pool.limit())
                .build();
    }

    private static List<String> names(List<? extends Definition> definitions) {
        return definitions.stream().map(Definition::name).toList();
    }

    private static Schema schema(ValueType type) {
        return Schema.newBuilder().setRoot(type(type)).build();
    }

    private static Type type(ValueType type) {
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
                }
            }
            case ValueType.Struct struct -> {
                var fields = SchemaOuterClass.Record.newBuilder();
                struct.fields().forEach((name, field) -> fields.addFields(
                        SchemaOuterClass.Field.newBuilder().setName(name).setType(type(field))));
                out.setRecord(fields);
            }
        }
        return out.build();
    }

    private static void write(StringBuilder out, Object value) {
        switch (value) {
            case Message message -> {
                out.append('{');
                String separator = "";
                // The fields that are set, in the order of their numbers.
                for (var field : message.getAllFields().entrySet()) {
                    out.append(separator);
                    Json.quote(out, field.getKey().getName());
                    out.append(':');
                    write(out, field.getValue());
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
            case EnumValueDescriptor constant -> Json.quote(out, constant.getName());
            case String text -> Json.quote(out, text);
            case Number _, Boolean _ -> out.append(value);
            default -> throw new AssertionError(value.getClass());
        }
    }
}
