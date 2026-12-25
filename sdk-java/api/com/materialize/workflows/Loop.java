package com.materialize.workflows;

/**
 * Steps that run one after the other, each on the state that the one before returned.
 *
 * {@snippet :
 * static final Loop<Long, Order> PACK = Loop.builder("pack", Long.class, Order.class).build();
 * }
 *
 * <p>Every step keeps its own result. If something that a step read changes, that step runs again, and
 * later ones only if their state differs. A plain Java loop in a handler starts over each time.
 *
 * <p>A workflow, a compute, a tool or another loop lists it in {@code loops} and runs it with
 * {@link WorkflowContext#loop}.
 *
 * @param <S> the state
 * @param <I> the input, which is the same for every step
 */
public final class Loop<S, I> implements Definition {
    private final String name;
    private final Class<S> state;
    private final Class<I> input;
    private final ValueType stateType;
    private final ValueType inputType;
    private final Grants grants;

    private Loop(Builder<S, I> from) {
        name = from.name;
        state = from.state;
        input = from.input;
        stateType = ValueType.of(this + ": state", state);
        inputType = ValueType.of(this + ": input", input);
        grants = from.grants.build();
    }

    /**
     * Starts a definition.
     *
     * @param name the portable name, which no workflow or compute of the application shares
     * @param state a public record or a scalar with only what the next step needs
     * @param input a public record or a scalar
     * @param <S> the state
     * @param <I> the input
     * @return a builder
     */
    public static <S, I> Builder<S, I> builder(String name, Class<S> state, Class<I> input) {
        return new Builder<>(name, state, input);
    }

    @Override
    public String name() {
        return name;
    }

    Class<S> state() {
        return state;
    }

    Class<I> input() {
        return input;
    }

    ValueType stateType() {
        return stateType;
    }

    ValueType inputType() {
        return inputType;
    }

    Grants grants() {
        return grants;
    }

    @Override
    public String toString() {
        return "loop " + name;
    }

    /**
     * Collects the grants of a step.
     *
     * @param <S> the state
     * @param <I> the input
     */
    public static final class Builder<S, I> {
        private final String name;
        private final Class<S> state;
        private final Class<I> input;
        private final Grants.Builder grants;

        private Builder(String name, Class<S> state, Class<I> input) {
            this.name = Checks.name("loop", name);
            this.state = state;
            this.input = input;
            this.grants = new Grants.Builder("loop " + name);
        }

        /**
         * Grants reads of these views.
         *
         * @param views what a step passes to {@link WorkflowContext#read(View, String)}
         * @return this builder
         */
        public Builder<S, I> reads(View<?>... views) {
            grants.reads(views);
            return this;
        }

        /**
         * Grants reads of the results of these workflows.
         *
         * @param workflows what a step passes to {@link WorkflowContext#read(Workflow, String)}
         * @return this builder
         */
        public Builder<S, I> reads(Workflow<?, ?>... workflows) {
            grants.reads(workflows);
            return this;
        }

        /**
         * Grants reads of the results of these decisions.
         *
         * @param decisions what a step passes to {@link WorkflowContext#read(Decision, String)}
         * @return this builder
         */
        public Builder<S, I> reads(Decision<?, ?>... decisions) {
            grants.reads(decisions);
            return this;
        }

        /**
         * Grants reads of how these sagas ended.
         *
         * @param sagas what a step passes to {@link WorkflowContext#read(Saga, String)}
         * @return this builder
         */
        public Builder<S, I> reads(Saga<?, ?>... sagas) {
            grants.reads(sagas);
            return this;
        }

        /**
         * Grants reads of the runs of these agents. Each works on the rows of a view.
         *
         * @param agents what a step passes to {@link WorkflowContext#read(Agent, String)}
         * @return this builder
         * @throws IllegalArgumentException if an agent works on a case. List that one in agents
         */
        public Builder<S, I> reads(Agent<?, ?>... agents) {
            grants.reads(agents);
            return this;
        }

        /**
         * Grants calls of these computes.
         *
         * @param computes what a step passes to {@link WorkflowContext#call(Compute, Object)}
         * @return this builder
         */
        public Builder<S, I> calls(Compute<?, ?>... computes) {
            grants.calls(computes);
            return this;
        }

        /**
         * Grants questions to these observables.
         *
         * @param observables what a step passes to {@link WorkflowContext#call(Observable, Object)}
         * @return this builder
         */
        public Builder<S, I> observes(Observable<?, ?>... observables) {
            grants.observes(observables);
            return this;
        }

        /**
         * Grants runs of these other loops.
         *
         * @param loops what a step passes to {@link WorkflowContext#loop}
         * @return this builder
         */
        public Builder<S, I> loops(Loop<?, ?>... loops) {
            grants.calls(loops);
            return this;
        }

        /**
         * Grants runs of these agents.
         *
         * @param agents what a step passes to {@link WorkflowContext#run}
         * @return this builder
         * @throws IllegalArgumentException if an agent works on a view. List that one in reads
         */
        public Builder<S, I> agents(Agent<?, ?>... agents) {
            grants.calls(agents);
            return this;
        }

        /**
         * Grants requests for these actions. Whatever runs the loop lists them too.
         *
         * @param actions what a step, or anything it calls, passes to {@link WorkflowContext#commit}
         * @return this builder
         */
        public Builder<S, I> commits(Action<?, ?>... actions) {
            grants.commits(actions);
            return this;
        }

        /**
         * Grants holds of these actions. Whatever runs the loop lists them too. To make a hold permanent, list
         * its action in commits as well.
         *
         * @param actions what a step, or anything it calls, passes to {@link WorkflowContext#maintain}. Each
         *     is {@linkplain Action.Builder#undoable undoable} or an allocation
         * @return this builder
         * @throws IllegalArgumentException if an action cannot be undone
         */
        public Builder<S, I> maintains(Action<?, ?>... actions) {
            grants.maintains(actions);
            return this;
        }

        /**
         * Checks the grants.
         *
         * @return the definition, which later changes to this builder do not affect
         * @throws IllegalArgumentException if a type has no portable form or an action is not listed
         */
        public Loop<S, I> build() {
            return new Loop<>(this);
        }
    }
}
