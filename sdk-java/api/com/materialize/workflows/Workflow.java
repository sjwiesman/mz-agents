package com.materialize.workflows;

/**
 * Gives each row of a view a result that follows every change.
 *
 * {@snippet :
 * static final Workflow<Order, String> SHIP =
 *         Workflow.builder("ship", ORDERS, String.class).calls(QUOTE).commits(BOOK).build();
 * }
 *
 * <p>A function can reach only what its definition lists.
 *
 * @param <I> the row that starts it
 * @param <O> the result
 */
public final class Workflow<I, O> implements Definition {
    private final String name;
    private final View<I> over;
    private final Class<O> output;
    private final ValueType outputType;
    private final Grants grants;

    private Workflow(Builder<I, O> from) {
        name = from.name;
        over = from.over;
        if (over == null) {
            throw new IllegalArgumentException(this + ": a view is required. Is a constant used before it is set?");
        }
        output = from.output;
        outputType = ValueType.of(this + ": output", output);
        grants = from.grants.build();
    }

    /**
     * Starts a definition.
     *
     * @param name the portable name, which no compute of the application shares
     * @param over the view whose rows start it. To read other rows of it, list it in reads too
     * @param output a public record or a scalar
     * @param <I> the row that starts it
     * @param <O> the result
     * @return a builder
     */
    public static <I, O> Builder<I, O> builder(String name, View<I> over, Class<O> output) {
        return new Builder<>(name, over, output);
    }

    @Override
    public String name() {
        return name;
    }

    View<I> over() {
        return over;
    }

    Class<O> output() {
        return output;
    }

    ValueType outputType() {
        return outputType;
    }

    Grants grants() {
        return grants;
    }

    @Override
    public String toString() {
        return "workflow " + name;
    }

    /**
     * Collects the grants of a workflow.
     *
     * @param <I> the row that starts it
     * @param <O> the result
     */
    public static final class Builder<I, O> {
        private final String name;
        private final View<I> over;
        private final Class<O> output;
        private final Grants.Builder grants;

        private Builder(String name, View<I> over, Class<O> output) {
            this.name = Checks.name("workflow", name);
            this.over = over;
            this.output = output;
            this.grants = new Grants.Builder("workflow " + name);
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
         * Grants reads of the results of these other workflows.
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
         * Grants holds of these actions. List those of every compute, loop and agent it calls too. To make a
         * hold permanent, list its action in commits as well.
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
        public Workflow<I, O> build() {
            return new Workflow<>(this);
        }
    }
}
