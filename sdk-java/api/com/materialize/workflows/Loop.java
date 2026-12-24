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
 * <p>A workflow lists it in {@link Workflow.Builder#loops} and runs it with {@link WorkflowContext#loop}.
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
         * @param views what a step passes to {@link WorkflowContext#read}
         * @return this builder
         */
        public Builder<S, I> reads(View<?>... views) {
            grants.reads(views);
            return this;
        }

        /**
         * Grants calls of these computes.
         *
         * @param computes what a step passes to {@link WorkflowContext#call}
         * @return this builder
         */
        public Builder<S, I> calls(Compute<?, ?>... computes) {
            grants.calls(computes);
            return this;
        }

        /**
         * Grants requests for these actions. The workflow that runs the loop lists them too.
         *
         * @param actions what a step, or anything it calls, passes to {@link WorkflowContext#commit}
         * @return this builder
         */
        public Builder<S, I> commits(Action<?, ?>... actions) {
            grants.commits(actions);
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
