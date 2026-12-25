package com.materialize.workflows;

/**
 * A part of a workflow that runs again on its own. If something it read changes, it runs again, and
 * its caller runs again only if the answer differs.
 *
 * {@snippet :
 * static final Compute<Order, Long> QUOTE =
 *         Compute.builder("quote", Order.class, Long.class).reads(RATES).build();
 * }
 *
 * <p>A function can reach only what its definition lists.
 *
 * @param <I> the input
 * @param <O> the answer
 */
public final class Compute<I, O> implements Definition {
    private final String name;
    private final Class<I> input;
    private final Class<O> output;
    private final ValueType inputType;
    private final ValueType outputType;
    private final Grants grants;

    private Compute(Builder<I, O> from) {
        name = from.name;
        input = from.input;
        output = from.output;
        inputType = ValueType.of(this + ": input", input);
        outputType = ValueType.of(this + ": output", output);
        grants = from.grants.build();
    }

    /**
     * Starts a definition.
     *
     * @param name the portable name, which no workflow of the application shares
     * @param input a public record or a scalar
     * @param output a public record or a scalar with only what the caller needs
     * @param <I> the input
     * @param <O> the answer
     * @return a builder
     */
    public static <I, O> Builder<I, O> builder(String name, Class<I> input, Class<O> output) {
        return new Builder<>(name, input, output);
    }

    @Override
    public String name() {
        return name;
    }

    Class<I> input() {
        return input;
    }

    Class<O> output() {
        return output;
    }

    ValueType inputType() {
        return inputType;
    }

    ValueType outputType() {
        return outputType;
    }

    Grants grants() {
        return grants;
    }

    @Override
    public String toString() {
        return "compute " + name;
    }

    /**
     * Collects the grants of a compute.
     *
     * @param <I> the input
     * @param <O> the answer
     */
    public static final class Builder<I, O> {
        private final String name;
        private final Class<I> input;
        private final Class<O> output;
        private final Grants.Builder grants;

        private Builder(String name, Class<I> input, Class<O> output) {
            this.name = Checks.name("compute", name);
            this.input = input;
            this.output = output;
            this.grants = new Grants.Builder("compute " + name);
        }

        /**
         * Grants reads of these views.
         *
         * @param views what the handler passes to {@link WorkflowContext#read(View, String)}
         * @return this builder
         */
        public Builder<I, O> reads(View<?>... views) {
            grants.reads(views);
            return this;
        }

        /**
         * Grants reads of the results of these workflows.
         *
         * @param workflows what the handler passes to {@link WorkflowContext#read(Workflow, String)}
         * @return this builder
         */
        public Builder<I, O> reads(Workflow<?, ?>... workflows) {
            grants.reads(workflows);
            return this;
        }

        /**
         * Grants reads of the results of these decisions.
         *
         * @param decisions what the handler passes to {@link WorkflowContext#read(Decision, String)}
         * @return this builder
         */
        public Builder<I, O> reads(Decision<?, ?>... decisions) {
            grants.reads(decisions);
            return this;
        }

        /**
         * Grants reads of how these sagas ended.
         *
         * @param sagas what the handler passes to {@link WorkflowContext#read(Saga, String)}
         * @return this builder
         */
        public Builder<I, O> reads(Saga<?, ?>... sagas) {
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
        public Builder<I, O> reads(Agent<?, ?>... agents) {
            grants.reads(agents);
            return this;
        }

        /**
         * Grants calls of these computes. What they read comes with them.
         *
         * @param computes what the handler passes to {@link WorkflowContext#call(Compute, Object)}
         * @return this builder
         */
        public Builder<I, O> calls(Compute<?, ?>... computes) {
            grants.calls(computes);
            return this;
        }

        /**
         * Grants questions to these observables.
         *
         * @param observables what the handler passes to {@link WorkflowContext#call(Observable, Object)}
         * @return this builder
         */
        public Builder<I, O> observes(Observable<?, ?>... observables) {
            grants.observes(observables);
            return this;
        }

        /**
         * Grants runs of these loops.
         *
         * @param loops what the handler passes to {@link WorkflowContext#loop}
         * @return this builder
         */
        public Builder<I, O> loops(Loop<?, ?>... loops) {
            grants.calls(loops);
            return this;
        }

        /**
         * Grants runs of these agents.
         *
         * @param agents what the handler passes to {@link WorkflowContext#run}
         * @return this builder
         * @throws IllegalArgumentException if an agent works on a view. List that one in reads
         */
        public Builder<I, O> agents(Agent<?, ?>... agents) {
            grants.calls(agents);
            return this;
        }

        /**
         * Grants requests for these actions. List those of every compute, loop and agent it calls too.
         *
         * @param actions what the handler, or anything it calls, passes to {@link WorkflowContext#commit}
         * @return this builder
         */
        public Builder<I, O> commits(Action<?, ?>... actions) {
            grants.commits(actions);
            return this;
        }

        /**
         * Grants holds of these actions. List those of everything it calls too. To make a hold permanent,
         * list its action in commits as well. The hold ends once nothing calls the compute any more.
         *
         * @param actions what the handler, or anything it calls, passes to {@link WorkflowContext#maintain}.
         *     Each is {@linkplain Action.Builder#undoable undoable} or an allocation
         * @return this builder
         * @throws IllegalArgumentException if an action cannot be undone
         */
        public Builder<I, O> maintains(Action<?, ?>... actions) {
            grants.maintains(actions);
            return this;
        }

        /**
         * Checks the grants.
         *
         * @return the definition, which later changes to this builder do not affect
         * @throws IllegalArgumentException if a type has no portable form or an action is not listed
         */
        public Compute<I, O> build() {
            return new Compute<>(this);
        }
    }
}
