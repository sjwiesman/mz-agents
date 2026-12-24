package com.materialize.workflows;

import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Message;
import com.materialize.workflows.internal.host.Expansion;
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
        for (Definition function : app.functions()) {
            switch (function) {
                case Loop<?, ?> _, Saga<?, ?> _, Agent<?, ?> _ -> {
                    // The core writes these functions from an expansion.
                }
                default -> out.addFunctions(function(function));
            }
        }
        app.actions().forEach(action -> out.addActions(action(action)));
        app.pools().forEach(pool -> out.addPools(pool(pool)));
        return out.build();
    }

    /** The message that the core expands into the functions of loops, sagas and agents. */
    static Expansion expansion(ApplicationDefinition app) {
        var out = Expansion.newBuilder().setApplication(application(app));
        for (Model model : app.models()) {
            out.addModelsBuilder()
                    .setName(model.name())
                    .setVersion(model.version())
                    .setTimeoutMs(model.timeoutMillis());
        }
        for (Definition function : app.functions()) {
            switch (function) {
                case Loop<?, ?> loop -> out.addLoopsBuilder()
                        .setName(loop.name())
                        .setState(schema(loop.stateType()))
                        .setInputs(schema(loop.inputType()))
                        .setGrants(grants(loop.grants()));
                case Saga<?, ?> saga -> out.addSagasBuilder()
                        .setName(saga.name())
                        .setOver(saga.over().name())
                        .setValue(schema(saga.outputType()))
                        .addAllActions(names(saga.actions()));
                case Agent<?, ?> agent -> out.addAgents(agent(agent));
                default -> {}
            }
        }
        return out.build();
    }

    private static com.materialize.workflows.internal.host.Agent.Builder agent(Agent<?, ?> agent) {
        var out = com.materialize.workflows.internal.host.Agent.newBuilder()
                .setName(agent.name())
                .setCase(schema(agent.subjectType()))
                .setModel(agent.model().name())
                .setInstructions(agent.instructions())
                .setOutput(schema(agent.outputType()))
                .setOutputJsonSchema(Json.schema(agent.outputType()));
        for (Tool<?, ?> tool : agent.tools().values()) {
            var described = out.addToolsBuilder()
                    .setName(tool.name())
                    .setDescription(tool.description())
                    .setParametersJsonSchema(Json.schema(tool.argumentsType()));
            tool.proposes()
                    .ifPresentOrElse(
                            action -> described.setProposes(action.name()),
                            () -> described.setGrants(grants(tool.grants())));
        }
        if (!agent.limits().isEmpty()) {
            var limits = out.getLimitsBuilder();
            agent.limits().forEach((name, limit) -> {
                switch (name) {
                    case "turns" -> limits.setTurns(limit);
                    case "calls" -> limits.setCalls(limit);
                    case "proposals" -> limits.setProposals(limit);
                    default -> throw new AssertionError(name);
                }
            });
        }
        return out;
    }

    private static com.materialize.workflows.internal.host.Grants grants(Grants grants) {
        return com.materialize.workflows.internal.host.Grants.newBuilder()
                .addAllViews(names(grants.views()))
                .addAllCalls(names(grants.calls()))
                .addAllCommit(names(grants.actions()))
                .build();
    }

    /** What a tool can use while it runs, as the core checks it. */
    static ApplicationOuterClass.Function tool(Tool<?, ?> tool) {
        return grants(ApplicationOuterClass.Function.newBuilder().setName(tool.name()), tool.grants())
                .build();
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
            default -> throw new AssertionError(definition);
        };
    }

    private static ApplicationOuterClass.Function.Builder function(String name, ValueType result, Grants grants) {
        return grants(ApplicationOuterClass.Function.newBuilder().setName(name).setResult(schema(result)), grants);
    }

    private static ApplicationOuterClass.Function.Builder grants(
            ApplicationOuterClass.Function.Builder function, Grants grants) {
        return function.addAllViews(names(grants.views()))
                .addAllCalls(names(grants.calls()))
                .addAllMaintain(names(grants.holds()))
                .addAllCommit(names(grants.actions()));
    }

    private static ApplicationOuterClass.Action action(Action<?, ?> action) {
        var provider = ApplicationOuterClass.Provider.newBuilder()
                .setReceipt(schema(action.receiptType()))
                .setTimeoutMs(action.timeoutMillis())
                .setLookupMs(action.lookupMillis())
                .setUndo(action.isUndoable())
                .setCompensate(action.isCompensable());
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
