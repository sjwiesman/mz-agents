package com.materialize.workflows;

/**
 * The code of one step of a {@link Loop}. Like any {@link WorkflowHandler} it can run again at any time, so
 * keep it deterministic.
 *
 * @param <S> the state
 * @param <I> the input
 */
@FunctionalInterface
public interface LoopHandler<S, I> {
    /**
     * Runs one step.
     *
     * @param ctx everything the step can use
     * @param position the number of the step, from zero
     * @param state what the step before returned, or the initial state
     * @param input the input of the whole loop
     * @return the new state, and whether to go on
     * @throws EffectUnknownException to pause until the outcome is known
     */
    Iteration<S> step(WorkflowContext ctx, long position, S state, I input) throws EffectUnknownException;
}
