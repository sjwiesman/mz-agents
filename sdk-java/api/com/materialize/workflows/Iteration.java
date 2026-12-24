package com.materialize.workflows;

import java.util.Objects;

/**
 * What one step of a {@link Loop} returns.
 *
 * {@snippet :
 * return left == 0 ? Iteration.stop(crates) : Iteration.next(crates + 1);
 * }
 *
 * @param <S> the state
 */
public sealed interface Iteration<S> {
    /**
     * The state after the step.
     *
     * @return the state
     */
    S state();

    /**
     * Goes on with the next step.
     *
     * @param state what the next step gets
     * @param <S> the state
     */
    record Next<S>(S state) implements Iteration<S> {
        /** Checks that there is a state. */
        public Next {
            Objects.requireNonNull(state, "state");
        }
    }

    /**
     * Ends the loop.
     *
     * @param state what {@link WorkflowContext#loop} returns
     * @param <S> the state
     */
    record Stop<S>(S state) implements Iteration<S> {
        /** Checks that there is a state. */
        public Stop {
            Objects.requireNonNull(state, "state");
        }
    }

    /**
     * Goes on with the next step.
     *
     * @param state what the next step gets
     * @param <S> the state
     * @return the result of this step
     */
    static <S> Iteration<S> next(S state) {
        return new Next<>(state);
    }

    /**
     * Ends the loop.
     *
     * @param state what {@link WorkflowContext#loop} returns
     * @param <S> the state
     * @return the result of this step
     */
    static <S> Iteration<S> stop(S state) {
        return new Stop<>(state);
    }
}
