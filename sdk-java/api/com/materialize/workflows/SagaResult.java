package com.materialize.workflows;

/**
 * How a {@link Saga} ended, from {@link WorkflowContext#read(Saga, String)}. A {@code switch} over the three
 * outcomes needs no default.
 *
 * @param <O> the result if every step went through
 */
public sealed interface SagaResult<O> {
    /**
     * Every step went through.
     *
     * @param value what the handler returned, which is null only if its type is {@code Void} or
     *     {@code Object}
     * @param <O> the result
     */
    record Succeeded<O>(O value) implements SagaResult<O> {}

    /**
     * A step was refused, and every earlier one is reversed.
     *
     * @param failedAction the name of the action that was refused
     * @param reason why it was refused
     * @param <O> the result if every step had gone through
     */
    record Compensated<O>(String failedAction, String reason) implements SagaResult<O> {}

    /**
     * A step was refused, and so was the reversal of an earlier one. That step and the ones before it stay in
     * place until somebody finishes the work.
     *
     * @param failedAction the name of the action that was refused
     * @param compensation the name of the action that could not be reversed
     * @param reason why the reversal was refused
     * @param <O> the result if every step had gone through
     */
    record Blocked<O>(String failedAction, String compensation, String reason) implements SagaResult<O> {}
}
