package com.materialize.workflows;

import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Message;
import com.materialize.workflows.internal.host.Expansion;
import java.util.List;
import mz_workflows_contracts.ApplicationOuterClass;
import mz_workflows_contracts.RulesOuterClass;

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
        app.views().forEach(view -> out.addViews(RuleCodec.view(view)));
        for (Definition function : app.functions()) {
            switch (function) {
                case Loop<?, ?> _, Saga<?, ?> _, Agent<?, ?> _ -> {
                    // The core writes these functions from an expansion.
                }
                default -> out.addFunctions(function(function));
            }
        }
        app.actions().forEach(action -> out.addActions(action(action)));
        app.observables().forEach(observable -> out.addObservables(observable(observable)));
        app.pools().forEach(pool -> out.addPools(RuleCodec.pool(pool)));
        app.counters().forEach(counter -> out.addCounters(RuleCodec.counter(counter)));
        return out.build();
    }

    /** The message that the core expands into the functions of loops, sagas and agents. */
    static Expansion expansion(ApplicationDefinition app) {
        var out = Expansion.newBuilder().setApplication(application(app));
        for (Model model : app.models()) {
            var described = out.addModelsBuilder()
                    .setName(model.name())
                    .setVersion(model.version())
                    .setTimeoutMs(model.timeoutMillis());
            if (model.rules().declared()) {
                described.setRules(settings(model.rules()));
            }
        }
        for (Definition function : app.functions()) {
            switch (function) {
                case Loop<?, ?> loop -> out.addLoopsBuilder()
                        .setName(loop.name())
                        .setState(Schemas.schema(loop.stateType()))
                        .setInputs(Schemas.schema(loop.inputType()))
                        .setGrants(grants(loop.grants()));
                case Saga<?, ?> saga -> out.addSagasBuilder()
                        .setName(saga.name())
                        .setOver(saga.over().name())
                        .setValue(Schemas.schema(saga.outputType()))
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
                .setModel(agent.model().name())
                .setInstructions(agent.instructions())
                .setOutput(Schemas.schema(agent.outputType()))
                .setOutputJsonSchema(agent.outputSchema())
                .addAllMaintain(names(agent.grants().holds()))
                .addAllCommit(names(agent.grants().actions()));
        agent.over()
                .ifPresentOrElse(
                        view -> out.setOver(view.name()), () -> out.setCase(Schemas.schema(agent.subjectType())));
        for (Tool<?, ?> tool : agent.tools().values()) {
            var described = out.addToolsBuilder()
                    .setName(tool.name())
                    .setDescription(tool.description())
                    .setParametersJsonSchema(ModelSchema.parameters(tool.arguments(), tool.argumentsType()));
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
                    case "request_bytes" -> limits.setRequestBytes(limit);
                    default -> throw new AssertionError(name);
                }
            });
        }
        return out;
    }

    private static com.materialize.workflows.internal.host.Grants grants(Grants grants) {
        return com.materialize.workflows.internal.host.Grants.newBuilder()
                .addAllViews(names(grants.views()))
                .addAllOutputs(names(grants.outputs()))
                .addAllCalls(names(grants.calls()))
                .addAllObserves(names(grants.observes()))
                .addAllMaintain(names(grants.holds()))
                .addAllCommit(names(grants.actions()))
                .build();
    }

    /** What a tool can use while it runs, as the core checks it. */
    static ApplicationOuterClass.Function tool(Tool<?, ?> tool) {
        return grants(ApplicationOuterClass.Function.newBuilder().setName(tool.name()), tool.grants())
                .build();
    }

    static RulesOuterClass.Rules rules(List<Rule> rules) {
        return RuleCodec.rules(rules);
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

    private static ApplicationOuterClass.Function function(Definition definition) {
        return switch (definition) {
            case Compute<?, ?> compute -> function(compute.name(), compute.outputType(), compute.grants())
                    .setCompute(ApplicationOuterClass.Compute.newBuilder().setArgs(Schemas.arguments(compute.inputType())))
                    .build();
            case Workflow<?, ?> workflow -> function(workflow.name(), workflow.outputType(), workflow.grants())
                    .setWorkflow(ApplicationOuterClass.Workflow.newBuilder().setOver(workflow.over().name()))
                    .build();
            case Decision<?, ?> decision -> {
                var kind = ApplicationOuterClass.Decision.newBuilder().setOver(decision.over().name());
                if (decision.rules().declared()) {
                    kind.setRules(settings(decision.rules()));
                }
                Page page = decision.page();
                if (page != null) {
                    kind.getPageBuilder()
                            .setItems(page.items())
                            .setKey(page.key())
                            .setLimit(page.limit());
                }
                yield function(decision.name(), decision.outputType(), decision.grants())
                        .setDecision(kind)
                        .build();
            }
            default -> throw new AssertionError(definition);
        };
    }

    private static ApplicationOuterClass.Function.Builder function(String name, ValueType result, Grants grants) {
        return grants(ApplicationOuterClass.Function.newBuilder().setName(name).setResult(Schemas.schema(result)), grants);
    }

    private static ApplicationOuterClass.Function.Builder grants(
            ApplicationOuterClass.Function.Builder function, Grants grants) {
        return function.addAllViews(names(grants.views()))
                .addAllOutputs(names(grants.outputs()))
                .addAllCalls(names(grants.calls()))
                .addAllObserves(names(grants.observes()))
                .addAllMaintain(names(grants.holds()))
                .addAllCommit(names(grants.actions()));
    }

    private static ApplicationOuterClass.Action action(Action<?, ?> action) {
        var out = ApplicationOuterClass.Action.newBuilder()
                .setName(action.name())
                .setTarget(Schemas.schema(action.targetType()))
                .setIdentity(action.key().identity());
        if (!action.isAllocation()) {
            return out.setProvider(provider(action)).build();
        }
        var allocation = out.getAllocationBuilder().setRules(settings(action.rules()));
        if (action.appliedBy() != null) {
            allocation.setAppliedBy(action.appliedBy().name());
        }
        return out.build();
    }

    private static ApplicationOuterClass.Provider provider(Action<?, ?> action) {
        var provider = ApplicationOuterClass.Provider.newBuilder()
                .setReceipt(Schemas.schema(action.receiptType()))
                .setTimeoutMs(action.timeoutMillis())
                .setLookupMs(action.lookupMillis())
                .setIdempotent(action.isIdempotent())
                .setUpdate(action.isUpdatable())
                .setUndo(action.isUndoable())
                .setCompensate(action.isCompensable());
        if (action.rules().declared()) {
            provider.setRules(settings(action.rules()));
        }
        return provider.build();
    }

    private static ApplicationOuterClass.Observable observable(Observable<?, ?> observable) {
        var out = ApplicationOuterClass.Observable.newBuilder()
                .setName(observable.name())
                .setVersion(observable.version())
                .setArgs(Schemas.arguments(observable.inputType()))
                .setResult(Schemas.schema(observable.outputType()))
                .setTimeoutMs(observable.timeoutMillis())
                .setTtlMs(observable.ttlMillis());
        if (observable.rules().declared()) {
            out.setRules(settings(observable.rules()));
        }
        return out.build();
    }

    private static ApplicationOuterClass.RuleSettings settings(RuleSet rules) {
        var out = ApplicationOuterClass.RuleSettings.newBuilder()
                .setWait(rules.waits())
                .setDeferMs(rules.place().defer().toMillis());
        // Zero keeps room for a waiting request at once. An absent field never keeps it.
        rules.place().reserveAfter().ifPresent(after -> out.setReserveAfterMs(after.toMillis()));
        return out.build();
    }

    private static List<String> names(List<? extends Definition> definitions) {
        return definitions.stream().map(Definition::name).toList();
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
