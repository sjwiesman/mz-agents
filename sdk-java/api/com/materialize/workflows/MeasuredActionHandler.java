package com.materialize.workflows;

/**
 * An {@link ActionHandler} that can report what the call used.
 *
 * @param <T> the target
 * @param <R> the receipt
 */
@FunctionalInterface
public interface MeasuredActionHandler<T, R> {
    /**
     * Makes the change. The rules of {@link ActionHandler#handle} apply.
     *
     * @param request identifies the request
     * @param target what to do
     * @return the receipt and its usage, or {@link Measured#unreported} if the service did not say
     * @throws Exception if there is no receipt
     */
    Measured<R> handle(ActionContext request, T target) throws Exception;
}
