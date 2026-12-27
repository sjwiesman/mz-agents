package com.materialize.workflows;

/**
 * Code that asks the service behind an {@link Observable}. It does I/O on a virtual thread of its own, like
 * an {@link ActionHandler}.
 *
 * @param <I> the input
 * @param <R> the answer
 */
@FunctionalInterface
public interface ObservationHandler<I, R> {
    /**
     * Asks the service. It changes nothing there.
     *
     * @param input the question
     * @return the answer
     * @throws ObservationFailedException if the service has no answer to give. The caller can catch it
     * @throws Exception if the service cannot be asked. The engine asks again after a pause, three times in
     *     all, and {@code mw.failures} then lists the question
     */
    R handle(I input) throws Exception;
}
