package com.materialize.workflows;

/** What the code of a {@link Saga} can do. */
public interface SagaContext {
    /**
     * Does one step and returns its receipt, which the next step can use.
     *
     * <p>If the step is refused, the handler ends here and the earlier steps are reversed, the latest first.
     * The handler never sees the refusal, so there is nothing to catch. Do not catch {@code Throwable}. If
     * nobody knows whether the step happened, the workflow pauses and reverses nothing.
     *
     * <p>A step that another workflow had already committed gives its receipt too. This saga does not
     * reverse it.
     *
     * @param action an action that the saga lists
     * @param target what to do
     * @param <T> the target
     * @param <R> the receipt
     * @return the receipt
     */
    <T, R> R commit(Action<T, R> action, T target);
}
