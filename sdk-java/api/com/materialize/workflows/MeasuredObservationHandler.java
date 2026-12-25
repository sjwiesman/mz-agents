package com.materialize.workflows;

/**
 * An {@link ObservationHandler} that can report what the call used.
 *
 * @param <I> the input
 * @param <R> the answer
 */
@FunctionalInterface
public interface MeasuredObservationHandler<I, R> {
    /**
     * Asks the service. The rules of {@link ObservationHandler#handle} apply.
     *
     * @param input the question
     * @return the answer and its usage, or {@link Measured#unreported} if the service did not say
     * @throws ObservationFailedException if the service has no answer to give
     * @throws Exception if the service cannot be asked
     */
    Measured<R> handle(I input) throws Exception;
}
