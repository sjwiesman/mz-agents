package com.materialize.workflows;

import java.util.Optional;

/**
 * Something that the model of an {@link Agent} can call.
 *
 * {@snippet :
 * static final Tool<Zone, Rate> LOOK_UP = Tool.builder(
 *                 "look_up", "Look up the price of a box in a zone.", Zone.class, Rate.class)
 *         .reads(RATES)
 *         .build();
 * }
 *
 * <p>The model reads the {@link Description} of each argument. It can leave out an argument with a
 * {@link DefaultJson}, and the handler then gets the default.
 *
 * <p>While a tool runs, it can reach only what it lists, whatever the other tools of the agent have.
 *
 * @param <A> the arguments that the model writes
 * @param <R> the result
 */
public final class Tool<A, R> {
    /** What the core adds to the description of a tool that proposes. The model has to see the same text. */
    private static final String PROPOSAL = "\n\nThis proposes a change for review. It does not carry it out.";

    private final String name;
    private final String description;
    private final Class<A> arguments;
    private final Class<R> result;
    private final ValueType.Struct argumentsType;
    private final ValueType resultType;
    private final String parameters;
    private final Grants grants;
    private final Optional<Action<R, ?>> proposes;

    private Tool(Builder<A, R> from, Optional<Action<R, ?>> proposes) {
        name = from.name;
        description = Checks.text(toString(), "the description", from.description);
        arguments = from.arguments;
        result = from.result;
        if (!(ValueType.of(this + ": arguments", arguments) instanceof ValueType.Struct struct)) {
            throw new IllegalArgumentException(this + ": the arguments are a record");
        }
        argumentsType = struct;
        resultType = ValueType.of(this + ": result", result);
        parameters = ModelSchema.parameters(arguments, argumentsType);
        grants = from.grants.build();
        this.proposes = proposes;
    }

    /**
     * Starts the definition of a tool that runs.
     *
     * @param name the name that the model uses
     * @param description tells the model when to use it
     * @param arguments a public record, which can be empty. The model sees its portable names
     * @param result a public record or a scalar
     * @param <A> the arguments
     * @param <R> the result
     * @return a builder
     */
    public static <A, R> Builder<A, R> builder(
            String name, String description, Class<A> arguments, Class<R> result) {
        return new Builder<>(name, description, arguments, result);
    }

    /**
     * Defines a tool that only proposes a target. Nothing happens until the workflow that ran the agent
     * takes the target from {@link AgentRun#proposed} and commits it.
     *
     * @param name the name that the model uses
     * @param description tells the model when to use it
     * @param arguments a public record. The model sees its portable names
     * @param action the action to propose. Its handler returns the target
     * @param <A> the arguments
     * @param <T> the target
     * @return the tool
     */
    public static <A, T> Tool<A, T> proposing(
            String name, String description, Class<A> arguments, Action<T, ?> action) {
        return new Tool<>(new Builder<>(name, description, arguments, action.target()), Optional.of(action));
    }

    /**
     * The name that the model uses.
     *
     * @return the name
     */
    public String name() {
        return name;
    }

    String description() {
        return description;
    }

    Class<A> arguments() {
        return arguments;
    }

    Class<R> result() {
        return result;
    }

    ValueType.Struct argumentsType() {
        return argumentsType;
    }

    ValueType resultType() {
        return resultType;
    }

    Grants grants() {
        return grants;
    }

    Optional<Action<R, ?>> proposes() {
        return proposes;
    }

    /** What the model gets to see. */
    String spec() {
        return Json.object(
                "description", Json.quote(proposes.isPresent() ? description + PROPOSAL : description),
                "name", Json.quote(name),
                "parameters", parameters);
    }

    @Override
    public String toString() {
        return "tool " + name;
    }

    /**
     * Collects the grants of a tool.
     *
     * @param <A> the arguments
     * @param <R> the result
     */
    public static final class Builder<A, R> {
        private final String name;
        private final String description;
        private final Class<A> arguments;
        private final Class<R> result;
        private final Grants.Builder grants;

        private Builder(String name, String description, Class<A> arguments, Class<R> result) {
            this.name = Checks.name("tool", name);
            this.description = description;
            this.arguments = arguments;
            this.result = result;
            this.grants = new Grants.Builder("tool " + name);
        }

        /**
         * Grants reads of these views.
         *
         * @param views what the handler passes to {@link WorkflowContext#read(View, String)}
         * @return this builder
         */
        public Builder<A, R> reads(View<?>... views) {
            grants.reads(views);
            return this;
        }

        /**
         * Grants reads of the results of these workflows.
         *
         * @param workflows what the handler passes to {@link WorkflowContext#read(Workflow, String)}
         * @return this builder
         */
        public Builder<A, R> reads(Workflow<?, ?>... workflows) {
            grants.reads(workflows);
            return this;
        }

        /**
         * Grants reads of the results of these decisions.
         *
         * @param decisions what the handler passes to {@link WorkflowContext#read(Decision, String)}
         * @return this builder
         */
        public Builder<A, R> reads(Decision<?, ?>... decisions) {
            grants.reads(decisions);
            return this;
        }

        /**
         * Grants reads of how these sagas ended.
         *
         * @param sagas what the handler passes to {@link WorkflowContext#read(Saga, String)}
         * @return this builder
         */
        public Builder<A, R> reads(Saga<?, ?>... sagas) {
            grants.reads(sagas);
            return this;
        }

        /**
         * Grants reads of the runs of these agents. Each works on the rows of a view.
         *
         * @param agents what the handler passes to {@link WorkflowContext#read(Agent, String)}
         * @return this builder
         * @throws IllegalArgumentException if an agent works on a case. List that one in agents
         */
        public Builder<A, R> reads(Agent<?, ?>... agents) {
            grants.reads(agents);
            return this;
        }

        /**
         * Grants calls of these computes.
         *
         * @param computes what the handler passes to {@link WorkflowContext#call(Compute, Object)}
         * @return this builder
         */
        public Builder<A, R> calls(Compute<?, ?>... computes) {
            grants.calls(computes);
            return this;
        }

        /**
         * Grants questions to these observables. If one has no answer, the model hears why.
         *
         * @param observables what the handler passes to {@link WorkflowContext#call(Observable, Object)}
         * @return this builder
         */
        public Builder<A, R> observes(Observable<?, ?>... observables) {
            grants.observes(observables);
            return this;
        }

        /**
         * Grants runs of these loops.
         *
         * @param loops what the handler passes to {@link WorkflowContext#loop}
         * @return this builder
         */
        public Builder<A, R> loops(Loop<?, ?>... loops) {
            grants.calls(loops);
            return this;
        }

        /**
         * Grants runs of these other agents.
         *
         * @param agents what the handler passes to {@link WorkflowContext#run}
         * @return this builder
         * @throws IllegalArgumentException if an agent works on a view. List that one in reads
         */
        public Builder<A, R> agents(Agent<?, ?>... agents) {
            grants.calls(agents);
            return this;
        }

        /**
         * Grants requests for these actions. Whatever runs the agent lists them too.
         *
         * <p>One run can ask for each key once. The same request again gets the first answer.
         *
         * @param actions what the handler, or anything it calls, passes to {@link WorkflowContext#commit}
         * @return this builder
         */
        public Builder<A, R> commits(Action<?, ?>... actions) {
            grants.commits(actions);
            return this;
        }

        /**
         * Grants holds of these actions. Whatever runs the agent lists them too. To make a hold permanent, list
         * its action in commits as well.
         *
         * <p>One run can ask for each key once, with one target. If the model can try several, put its choice
         * in the key.
         *
         * @param actions what the handler, or anything it calls, passes to {@link WorkflowContext#maintain}.
         *     Each is {@linkplain Action.Builder#undoable undoable} or an allocation
         * @return this builder
         * @throws IllegalArgumentException if an action cannot be undone
         */
        public Builder<A, R> maintains(Action<?, ?>... actions) {
            grants.maintains(actions);
            return this;
        }

        /**
         * Checks the types and the grants.
         *
         * @return the tool, which later changes to this builder do not affect
         * @throws IllegalArgumentException if a type has no portable form or an action is not listed
         */
        public Tool<A, R> build() {
            return new Tool<>(this, Optional.empty());
        }
    }
}
