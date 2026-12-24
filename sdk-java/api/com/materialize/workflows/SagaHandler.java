package com.materialize.workflows;

/**
 * The code of a {@link Saga}. It runs again from the top whenever a receipt arrives, so keep it
 * deterministic.
 *
 * @param <I> the row that starts it
 * @param <O> the result if every step goes through
 */
@FunctionalInterface
public interface SagaHandler<I, O> {
    /**
     * Asks for the steps in order.
     *
     * @param saga asks for a step
     * @param row the row that started the saga
     * @return the result, which counts only if every step went through
     */
    O handle(SagaContext saga, I row);
}
